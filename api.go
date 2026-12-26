package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/lib/pq"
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

func (s Store) submit(j Job, trace string) (string, error) {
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
		return "", fmt.Errorf("invalid job limits")
	}
	tx, e := s.Begin()
	if e != nil {
		return "", e
	}
	defer tx.Rollback()
	var now time.Time
	if e = tx.QueryRow("select clock_timestamp()").Scan(&now); e != nil {
		return "", e
	}
	var next any
	if j.Cron != "" {
		if len(j.Parents) > 0 || !j.At.IsZero() || (j.Policy != "skip" && j.Policy != "once" && j.Policy != "catchup") {
			return "", fmt.Errorf("invalid cron options")
		}
		cal, e := parse(j.Cron, j.Zone)
		if e != nil {
			return "", e
		}
		n := cal.Next(now)
		if n.IsZero() {
			return "", fmt.Errorf("no occurrence")
		}
		next = n
	} else if j.At.IsZero() {
		j.At = now
	}
	raw, _ := json.Marshal(j.Payload)
	var id string
	e = tx.QueryRow(`INSERT INTO jobs(tenant,payload,priority,max_attempts,schedule,zone,policy,next_at,trace) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id`, j.Tenant, string(raw), j.Priority, j.Max, j.Cron, j.Zone, j.Policy, next, trace).Scan(&id)
	if e != nil {
		return "", e
	}
	if j.Cron == "" {
		if _, e = tx.Exec(enqueue, id, j.At); e != nil {
			return "", e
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
				return "", e
			}
			if cyclic {
				return "", fmt.Errorf("dependency cycle")
			}
		}
		for _, parent := range j.Parents {
			var got string
			e = tx.QueryRow(`INSERT INTO dependencies SELECT $1,id FROM jobs WHERE id=$2 AND tenant=$3 AND schedule='' AND id<>$1 RETURNING parent`, id, parent, j.Tenant).Scan(&got)
			if e != nil {
				return "", fmt.Errorf("invalid dependency: %w", e)
			}
		}
		if len(j.Parents) > 0 {
			if _, e = tx.Exec("UPDATE runs SET state='blocked' WHERE job_id=$1", id); e != nil {
				return "", e
			}
		}
	}
	return id, tx.Commit()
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
func (s Store) api() *http.ServeMux {
	m := http.NewServeMux()
	m.HandleFunc("GET /metrics", s.metrics)
	m.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var j Job
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536))
		dec.DisallowUnknownFields()
		if e := dec.Decode(&j); e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		parent, end := span("", "submit", 0)
		defer end()
		id, e := s.submit(j, parent)
		if e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(map[string]string{"id": id})
	})
	m.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		var data []byte
		e := s.QueryRow(`SELECT (to_jsonb(j)-'trace')||jsonb_build_object('runs',coalesce((SELECT jsonb_agg(x) FROM (SELECT r.*,f.result FROM runs r LEFT JOIN effects f ON r.id=f.run_id WHERE job_id=j.id ORDER BY scheduled_for DESC LIMIT 100)x),'[]')) FROM jobs j WHERE id=$1`, r.PathValue("id")).Scan(&data)
		if e != nil {
			respond(w, e)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
	})
	m.HandleFunc("DELETE /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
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
