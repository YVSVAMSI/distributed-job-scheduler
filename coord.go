package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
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
func elect(c *kv.Client, s *concurrency.Session, id string) {
	el := concurrency.NewElection(s, prefix+"leader")
	ctx := context.Background()
	if e := el.Campaign(ctx, id); e != nil {
		log.Fatal(e)
	}
	log.Println("leader", id)
	last := ""
	for ; ; time.Sleep(350 * time.Millisecond) {
		nodes, e := values(ctx, c, "scheduler/")
		if e != nil {
			continue
		}
		data, _ := json.Marshal(assign(nodes))
		if string(data) == last {
			continue
		}
		r, e := c.Txn(ctx).If(kv.Compare(kv.CreateRevision(el.Key()), "=", el.Rev())).Then(kv.OpPut(prefix+"owners", string(data), kv.WithLease(s.Lease()))).Commit()
		if e == nil && r.Succeeded {
			last = string(data)
			log.Println("rebalanced", len(nodes))
		}
	}
}

type routing struct {
	shards  []int
	workers []string
}

func discover(c *kv.Client, id string) (r routing) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, e := c.Get(ctx, prefix+"owners")
	if e != nil || len(resp.Kvs) != 1 {
		return
	}
	var m owners
	if json.Unmarshal(resp.Kvs[0].Value, &m) != nil {
		return
	}
	for i, v := range m {
		if v == id {
			r.shards = append(r.shards, i)
		}
	}
	r.workers, _ = values(ctx, c, "worker/")
	return
}
