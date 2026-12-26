package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/lib/pq"
	kv "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"log"
	"os"
	"strings"
	"time"
)

const prefix = "/scheduler/v1/"

type owners [64]string

// Rendezvous hashing preserves the owners of unaffected shards on departure.
func assign(nodes []string) (m owners) {
	for i := range m {
		var best [32]byte
		for _, n := range nodes {
			score := sha256.Sum256([]byte(fmt.Sprintf("%d/%s", i, n)))
			if bytes.Compare(score[:], best[:]) > 0 {
				best = score
				m[i] = n
			}
		}
	}
	return
}
func values(ctx context.Context, c *kv.Client, path string) (out []string, e error) {
	r, e := c.Get(ctx, prefix+path, kv.WithPrefix())
	if e != nil {
		return nil, e
	}
	for _, v := range r.Kvs {
		out = append(out, string(v.Value))
	}
	return
}
func register(role, value string) (*kv.Client, *concurrency.Session) {
	c, e := kv.New(kv.Config{Endpoints: strings.Split(os.Getenv("ETCD_ENDPOINTS"), ","), DialTimeout: 3 * time.Second})
	if e != nil {
		log.Fatal(e)
	}
	s, e := concurrency.NewSession(c, concurrency.WithTTL(5))
	if e != nil {
		log.Fatal(e)
	}
	_, e = c.Put(context.Background(), fmt.Sprintf("%s%s/%x", prefix, role, s.Lease()), value, kv.WithLease(s.Lease()))
	if e != nil {
		log.Fatal(e)
	}
	go func() { <-s.Done(); log.Fatal("membership expired") }()
	return c, s
}
func (db Store) elect(c *kv.Client, s *concurrency.Session, id string) {
	el := concurrency.NewElection(s, prefix+"leader")
	ctx := context.Background()
	if e := el.Campaign(ctx, id); e != nil {
		log.Fatal(e)
	}
	log.Println("leader", id)
	var last owners
	published := false
	for ; ; time.Sleep(350 * time.Millisecond) {
		nodes, e := values(ctx, c, "scheduler/")
		if e != nil {
			continue
		}
		next := assign(nodes)
		if published && next == last {
			continue
		}
		published = false
		leader := kv.Compare(kv.CreateRevision(el.Key()), "=", el.Rev())
		view, e := db.rebalance(next, func() error {
			check, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			r, e := c.Txn(check).If(leader).Then(kv.OpGet(el.Key())).Commit()
			if e != nil {
				return e
			}
			if !r.Succeeded {
				return fmt.Errorf("leadership expired")
			}
			return nil
		})
		if e != nil {
			log.Print(e)
			continue
		}
		data, _ := json.Marshal(view)
		r, e := c.Txn(ctx).If(kv.Compare(kv.CreateRevision(el.Key()), "=", el.Rev())).Then(kv.OpPut(prefix+"owners", string(data), kv.WithLease(s.Lease()))).Commit()
		if e == nil && r.Succeeded {
			last = next
			published = true
			log.Println("rebalanced", len(nodes))
		}
	}
}

type routing struct {
	grants
	workers []string
}

func discover(c *kv.Client, id string) (r routing) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, e := c.Get(ctx, prefix+"owners")
	if e != nil || len(resp.Kvs) != 1 {
		return
	}
	var m assignment
	if json.Unmarshal(resp.Kvs[0].Value, &m) != nil {
		return
	}
	r.grants = m.forNode(id)
	r.workers, _ = values(ctx, c, "worker/")
	return
}

type ownership struct {
	Owner string
	Epoch int64
}
type assignment [64]ownership
type grants struct {
	shards []int
	epochs []int64
}

func (a assignment) forNode(id string) (g grants) {
	for i, v := range a {
		if v.Owner == id {
			g.shards = append(g.shards, i)
			g.epochs = append(g.epochs, v.Epoch)
		}
	}
	return
}

// Serialize map transitions in PostgreSQL. Verify leadership while holding the
// transition lock so an old leader cannot overwrite a newer committed generation.
func (db Store) rebalance(m owners, verify func() error) (a assignment, err error) {
	tx, err := db.Begin()
	if err != nil {
		return a, err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("LOCK TABLE shard_epochs IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return a, err
	}
	_, err = tx.Exec(`UPDATE shard_epochs e SET owner=x.name,epoch=e.epoch+1
 FROM unnest($1::text[]) WITH ORDINALITY x(name,pos)
 WHERE e.shard=x.pos-1 AND e.owner<>x.name`, pq.Array(m[:]))
	if err != nil {
		return a, err
	}
	rows, err := tx.Query("SELECT shard,owner,epoch FROM shard_epochs")
	if err != nil {
		return a, err
	}
	defer rows.Close()
	for rows.Next() {
		var i int
		var v ownership
		if err = rows.Scan(&i, &v.Owner, &v.Epoch); err != nil {
			return a, err
		}
		a[i] = v
	}
	if err = rows.Err(); err != nil {
		return a, err
	}
	if verify != nil {
		if err = verify(); err != nil {
			return a, err
		}
	}
	return a, tx.Commit()
}
