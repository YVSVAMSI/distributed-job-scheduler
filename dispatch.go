package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"google.golang.org/grpc/status"
	"log"
	"math/rand/v2"
	"scheduler/rpc"
	"time"
)

type Payload struct {
	Text     string `json:"text"`
	Duration int    `json:"duration_ms"`
	Fail     int    `json:"fail_first"`
}
type worker struct {
	rpc.UnimplementedWorkerServer
	s     Store
	slots chan struct{}
}

func (w *worker) Execute(ctx context.Context, t *rpc.Ticket) (*rpc.Ack, error) {
	select {
	case w.slots <- struct{}{}:
	default:
		return nil, status.Error(codes.ResourceExhausted, "busy")
	}
	c := Claim{t.RunId, t.Token}
	if e := w.s.renew(c, true); e != nil {
		<-w.slots
		return nil, status.Error(codes.FailedPrecondition, e.Error())
	}
	go func() {
		defer func() { <-w.slots }()
		_, operation := span(t.Traceparent, "execute and commit", c.ID)
		defer operation.End()
		if e := w.work(c); e != nil {
			log.Print(c, e)
		}
	}()
	return &rpc.Ack{}, nil
}
func (w *worker) work(c Claim) error {
	var raw []byte
	var attempt int
	if e := w.s.QueryRow("SELECT payload,attempt FROM runs JOIN jobs ON jobs.id=job_id WHERE runs.id=$1", c.ID).Scan(&raw, &attempt); e != nil {
		return e
	}
	var p Payload
	if e := json.Unmarshal(raw, &p); e != nil {
		return w.s.fail(c)
	}
	duration := time.Duration(p.Duration) * time.Millisecond
	due := time.Now().Add(duration)
	timer := time.NewTimer(duration)
	defer timer.Stop()
	beat := time.NewTicker(w.s.lease / 3)
	defer beat.Stop()
	for time.Now().Before(due) {
		select {
		case <-beat.C:
			if !time.Now().Before(due) {
				break
			}
			if e := w.s.renew(c, false); e != nil {
				return e
			}
		case <-timer.C:
		}
	}
	if attempt <= p.Fail {
		return w.s.fail(c)
	}
	return w.s.complete(c, p.Text)
}
func jitter() time.Duration { return time.Duration(rand.IntN(20)+1) * time.Millisecond }
func (s Store) dispatch(conn *grpc.ClientConn, c Claim) {
	time.Sleep(jitter())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var parent string
	if e := s.QueryRow("SELECT trace FROM runs JOIN jobs ON jobs.id=job_id WHERE runs.id=$1", c.ID).Scan(&parent); e != nil {
		log.Print(e)
		return
	}
	trace, operation := span(parent, "dispatch", c.ID)
	defer operation.End()
	_, e := rpc.NewWorkerClient(conn).Execute(ctx, &rpc.Ticket{RunId: c.ID, Token: c.Token, Traceparent: trace})
	if status.Code(e) == codes.ResourceExhausted {
		// Explicit refusal before start consumes no attempt. Never recycle the token.
		_, e = s.Exec(`UPDATE runs SET state='pending',attempt=attempt-1,available=now()+interval '200 ms'*(1+random()),lease_expiry=NULL WHERE id=$1 AND fencing_token=$2 AND state='leased'`, c.ID, c.Token)
		time.Sleep(50 * time.Millisecond)
	}
	if e != nil {
		log.Print(c, e)
	}
}
func (s Store) schedule(id string, limit int) {
	creds, err := workerTransport()
	if err != nil {
		log.Fatal(err)
	}
	stmt, err := s.schedulerPlan()
	if err != nil {
		log.Fatal(err)
	}
	if stmt != nil {
		defer stmt.Close()
	}
	client, session := register("scheduler", id)
	go s.elect(client, session, id)
	go func() {
		for ; ; time.Sleep(100 * time.Millisecond) {
			if e := s.reap(); e != nil {
				log.Print(e)
			}
			if e := s.unblock(); e != nil {
				log.Print(e)
			}
			if e := s.tick(); e != nil {
				log.Print(e)
			}
		}
	}()
	slots := make(chan struct{}, limit)
	conns := map[string]*grpc.ClientConn{}
	for {
		r := discover(client, id)
		active := map[string]bool{}
		for _, addr := range r.workers {
			active[addr] = true
			if conns[addr] == nil {
				cc, e := grpc.NewClient(addr, grpc.WithTransportCredentials(creds.Clone()))
				if e != nil {
					log.Fatal(e)
				}
				conns[addr] = cc
			}
		}
		for addr, cc := range conns {
			if !active[addr] {
				cc.Close()
				delete(conns, addr)
			}
		}
		end := time.Now().Add(350 * time.Millisecond)
		for time.Now().Before(end) {
			if len(r.shards) == 0 || len(r.workers) == 0 {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			slots <- struct{}{}
			c, e := s.claimPrepared(r.grants, stmt)
			if e != nil {
				<-slots
				if e != sql.ErrNoRows {
					log.Print(e)
				}
				time.Sleep(jitter())
				continue
			}
			cc := conns[r.workers[rand.IntN(len(r.workers))]]
			go func() { defer func() { <-slots }(); s.dispatch(cc, c) }()
		}
	}
}
