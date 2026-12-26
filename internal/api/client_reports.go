package api

import (
	"cmp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
)

const (
	clientsPerUser    = 16
	clientSilentAfter = 90 * time.Second
	clientForgotten   = time.Hour

	cacheDiskLowPercent = 5
	cacheDiskLowBytes   = 20 << 30
)

// clientReports holds the last report of each client of each user. File names of the user are in it,
// so nothing of it goes into the log.
type clientReports struct {
	mu    sync.Mutex
	users map[int64]map[gen.ClientId]*clientReport
}

type clientReport struct {
	id        gen.ClientId
	at        time.Time
	status    gen.ClientStatus
	diskLowAt time.Time // since when the disk of the cache is nearly full
}

func (r *clientReports) put(userID int64, id gen.ClientId, status gen.ClientStatus, now time.Time) {
	report := &clientReport{id: id, at: now, status: status}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forget(now)
	if r.users == nil {
		r.users = make(map[int64]map[gen.ClientId]*clientReport)
	}
	clients := r.users[userID]
	if clients == nil {
		clients = make(map[gen.ClientId]*clientReport)
		r.users[userID] = clients
	}
	before := clients[id]
	if cacheDiskLow(status) {
		report.diskLowAt = now
		if before != nil && !before.diskLowAt.IsZero() {
			report.diskLowAt = before.diskLowAt
		}
	}
	if before == nil && len(clients) >= clientsPerUser {
		oldest := report
		for _, client := range clients {
			if client.at.Before(oldest.at) {
				oldest = client
			}
		}
		delete(clients, oldest.id)
	}
	clients[id] = report
}

func (r *clientReports) forget(now time.Time) {
	for userID, clients := range r.users {
		for id, client := range clients {
			if now.Sub(client.at) >= clientForgotten {
				delete(clients, id)
			}
		}
		if len(clients) == 0 {
			delete(r.users, userID)
		}
	}
}

// of returns the clients of the user in an order that a new report does not change. Nobody may
// change them.
func (r *clientReports) of(userID int64, now time.Time) []*clientReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forget(now)
	found := make([]*clientReport, 0, len(r.users[userID]))
	for _, client := range r.users[userID] {
		found = append(found, client)
	}
	slices.SortFunc(found, func(a, b *clientReport) int {
		return cmp.Or(strings.Compare(a.status.Host, b.status.Host), strings.Compare(string(a.id), string(b.id)))
	})
	return found
}

func (c *clientReport) silent(now time.Time) bool { return now.Sub(c.at) > clientSilentAfter }

func cacheDiskLow(status gen.ClientStatus) bool {
	if status.CacheTotalBytes == 0 {
		return false
	}
	return status.CacheFreeBytes < cacheDiskLowBytes || status.CacheFreeBytes < status.CacheTotalBytes/100*cacheDiskLowPercent
}
