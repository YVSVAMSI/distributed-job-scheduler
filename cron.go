package main

import (
	"database/sql"
	"fmt"
	"github.com/robfig/cron/v3"
	"strings"
	"time"
)

const enqueue = `INSERT INTO runs(job_id,tenant,priority,shard,scheduled_for,available)
SELECT id,tenant,priority,get_byte(uuid_send(id),0)%64,$2,$2 FROM jobs WHERE id=$1 ON CONFLICT(job_id,scheduled_for) DO NOTHING`

func parse(spec, zone string) (cron.Schedule, error) {
	if _, e := time.LoadLocation(zone); e != nil || zone == "Local" || len(strings.Fields(spec)) != 5 || strings.ContainsAny(spec, "@=") {
		return nil, fmt.Errorf("expected IANA zone and five cron fields")
	}
	return cron.ParseStandard("CRON_TZ=" + zone + " " + spec)
}
func plan(cal cron.Schedule, next, now time.Time, policy string) (due []time.Time, cursor time.Time) {
	if next.After(now) {
		return nil, next
	}
	if policy != "catchup" {
		if policy == "once" || now.Sub(next) < time.Minute {
			due = append(due, next)
		}
		return due, cal.Next(now)
	}
	for !next.After(now) && len(due) < 64 && !next.IsZero() {
		due = append(due, next)
		next = cal.Next(next)
	}
	return due, next
}

// Serialize cursor movement and occurrence creation in the same transaction.
func (s Store) tick() error {
	tx, e := s.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var id, spec, zone, policy string
	var next, now time.Time
	e = tx.QueryRow(`SELECT id,schedule,zone,policy,next_at,now() FROM jobs WHERE next_at<=now() AND NOT cancelled ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id, &spec, &zone, &policy, &next, &now)
	if e == sql.ErrNoRows {
		return nil
	}
	if e != nil {
		return e
	}
	cal, e := parse(spec, zone)
	if e != nil {
		return e
	}
	due, cursor := plan(cal, next, now, policy)
	for _, at := range due {
		if _, e = tx.Exec(enqueue, id, at); e != nil {
			return e
		}
	}
	if _, e = tx.Exec("UPDATE jobs SET next_at=$2 WHERE id=$1", id, cursor); e != nil {
		return e
	}
	return tx.Commit()
}
