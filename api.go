package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel/attribute"
	"io"
	"net/http"
	"time"
)

type Job struct {
	Tenant   string    `json:"tenant"`
	Payload  Payload   `json:"payload"`
	Priority int       `json:"priority"`
	Max      int       `json:"max_attempts"`
	At       time.Time `json:"at"`
	Cron     string    `json:"cron"`
	Zone     string    `json:"timezone"`
	Policy   string    `json:"missed"`
	Parents  []string  `json:"depends_on"`
}

var errKeyConflict = errors.New("idempotency key already used with a different request")

func (s Store) submit(j Job, trace string) (string, error) {
	id, _, e := s.create(j, trace, "", nil)
	return id, e
}
func (s Store) create(j Job, trace, key string, body []byte) (string, bool, error) {
	if len(key) > 512 {
		return "", false, fmt.Errorf("idempotency key too long")
	}
	if key == "" {
		body = nil
	}
	if j.Max == 0 {
		j.Max = 4
	}
	if j.Zone == "" {
		j.Zone = "UTC"
	}
	if j.Policy == "" {
		j.Policy = "once"
	}
	if len(j.Tenant) == 0 || len(j.Tenant) > 128 || j.Max < 1 || j.Max > 100 || j.Priority < 0 || j.Priority > 9 || j.Payload.Duration < 0 || j.Payload.Duration > 86400000 || len(j.Parents) > 100 {
		return "", false, fmt.Errorf("invalid job limits")
	}
	tx, e := s.Begin()
	if e != nil {
		return "", false, e
	}
	defer tx.Rollback()
	var now time.Time
	if e = tx.QueryRow("select clock_timestamp()").Scan(&now); e != nil {
		return "", false, e
	}
	var next any
	if j.Cron != "" {
		if len(j.Parents) > 0 || !j.At.IsZero() || (j.Policy != "skip" && j.Policy != "once" && j.Policy != "catchup") {
			return "", false, fmt.Errorf("invalid cron options")
		}
		cal, e := parse(j.Cron, j.Zone)
		if e != nil {
			return "", false, e
		}
		n := cal.Next(now)
		if n.IsZero() {
			return "", false, fmt.Errorf("no occurrence")
		}
		next = n
	} else if j.At.IsZero() {
		j.At = now
	}
	raw, _ := json.Marshal(j.Payload)
	var id string
	e = tx.QueryRow(`INSERT INTO jobs(tenant,payload,priority,max_attempts,schedule,zone,policy,next_at,trace,request_key,request_body)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,nullif($10,''),$11)
 ON CONFLICT(tenant,request_key) DO NOTHING RETURNING id`, j.Tenant, string(raw), j.Priority, j.Max, j.Cron, j.Zone, j.Policy, next, trace, key, body).Scan(&id)
	if e == sql.ErrNoRows && key != "" {
		// The unique index waits for a competing transaction. This next statement
		// gets a fresh READ COMMITTED snapshot of the winner.
		var original []byte
		if e = tx.QueryRow("SELECT id,request_body FROM jobs WHERE tenant=$1 AND request_key=$2", j.Tenant, key).Scan(&id, &original); e != nil {
			return "", false, e
		}
		if !bytes.Equal(original, body) {
			return "", false, errKeyConflict
		}
		return id, true, nil
	}
	if e != nil {
		return "", false, e
	}
	if j.Cron == "" {
		if _, e = tx.Exec(enqueue, id, j.At); e != nil {
			return "", false, e
		}
		if len(j.Parents) > 0 {
			// Follow all candidate parents before inserting any edge. UNION also
			// terminates if imported data already contains a cycle.
			var cyclic bool
			e = tx.QueryRow(`WITH RECURSIVE job_deps(id) AS (
 SELECT unnest($1::uuid[])
 UNION
 SELECT d.parent FROM dependencies d JOIN job_deps p ON d.child=p.id
) SELECT EXISTS(SELECT 1 FROM job_deps WHERE id=$2)`, pq.Array(j.Parents), id).Scan(&cyclic)
			if e != nil {
				return "", false, e
			}
			if cyclic {
				return "", false, fmt.Errorf("dependency cycle")
			}
		}
		for _, parent := range j.Parents {
			var got string
			e = tx.QueryRow(`INSERT INTO dependencies SELECT $1,id FROM jobs WHERE id=$2 AND tenant=$3 AND schedule='' AND id<>$1 RETURNING parent`, id, parent, j.Tenant).Scan(&got)
			if e != nil {
				return "", false, fmt.Errorf("invalid dependency: %w", e)
			}
		}
		if len(j.Parents) > 0 {
			if _, e = tx.Exec("UPDATE runs SET state='blocked' WHERE job_id=$1", id); e != nil {
				return "", false, e
			}
		}
	}
	return id, false, tx.Commit()
}
func (s Store) unblock() error {
	_, e := s.Exec(`WITH ready AS (
SELECT r.id,bool_or(p.state IN ('dead','cancelled')) AS bad FROM runs r
JOIN dependencies d ON d.child=r.job_id JOIN runs p ON p.job_id=d.parent
WHERE r.state='blocked' GROUP BY r.id HAVING bool_and(p.state='done') OR bool_or(p.state IN ('dead','cancelled')) LIMIT 256)
UPDATE runs SET state=CASE WHEN bad THEN 'cancelled' ELSE 'pending' END,
finished=CASE WHEN bad THEN now() END FROM ready WHERE runs.id=ready.id AND state='blocked'`)
	return e
}
func (s Store) cancel(id string) error {
	tx, e := s.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if e = tx.QueryRow("UPDATE jobs SET cancelled=true,next_at=NULL WHERE id=$1 RETURNING id", id).Scan(&id); e != nil {
		return e
	}
	_, e = tx.Exec("UPDATE runs SET state='cancelled',finished=clock_timestamp(),lease_expiry=NULL WHERE job_id=$1 AND state NOT IN ('done','dead','cancelled')", id)
	if e != nil {
		return e
	}
	return tx.Commit()
}
func (s Store) api() *http.ServeMux { return s.routes(false) }

func (s Store) routes(protected bool) *http.ServeMux {
	m := http.NewServeMux()
	m.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		if protected && identity(r.TLS) != "monitor" {
			w.WriteHeader(403)
			return
		}
		s.metrics(w, r)
	})
	// Jobs and their tenant are immutable. Check the resolved ID before either read or cancellation.
	owns := func(w http.ResponseWriter, r *http.Request) bool {
		if !protected {
			return true
		}
		var tenant string
		if err := s.QueryRow("select tenant from jobs where id=$1", r.PathValue("id")).Scan(&tenant); err != nil || identity(r.TLS) != "tenant:"+tenant {
			http.NotFound(w, r)
			return false
		}
		return true
	}
	m.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var j Job
		raw, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
		if e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if e := dec.Decode(&j); e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		if dec.Decode(new(any)) != io.EOF {
			http.Error(w, "expected one JSON object", 400)
			return
		}
		if protected && identity(r.TLS) != "tenant:"+j.Tenant {
			w.WriteHeader(403)
			return
		}
		parent, operation := span("", "submit", 0)
		defer operation.End()
		id, replay, e := s.create(j, parent, r.Header.Get("Idempotency-Key"), raw)
		if errors.Is(e, errKeyConflict) {
			http.Error(w, e.Error(), 409)
			return
		}
		if e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		operation.SetAttributes(attribute.String("job.id", id))
		if replay {
			w.WriteHeader(200)
		} else {
			w.WriteHeader(201)
		}
		json.NewEncoder(w).Encode(map[string]string{"id": id})
	})
	m.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !owns(w, r) {
			return
		}
		var data []byte
		e := s.QueryRow(`SELECT (to_jsonb(j)-'trace'-'request_key'-'request_body')||jsonb_build_object('runs',coalesce((SELECT jsonb_agg(x) FROM (SELECT r.*,f.result FROM runs r LEFT JOIN effects f ON r.id=f.run_id WHERE job_id=j.id ORDER BY scheduled_for DESC LIMIT 100)x),'[]')) FROM jobs j WHERE id=$1`, r.PathValue("id")).Scan(&data)
		if e != nil {
			respond(w, e)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
	})
	m.HandleFunc("DELETE /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !owns(w, r) {
			return
		}
		if e := s.cancel(r.PathValue("id")); e != nil {
			respond(w, e)
			return
		}
		w.WriteHeader(204)
	})
	return m
}
func respond(w http.ResponseWriter, e error) {
	if e == sql.ErrNoRows {
		http.Error(w, "unknown job", 404)
		return
	}
	http.Error(w, e.Error(), 500)
}
