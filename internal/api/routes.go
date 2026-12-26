package api

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
)

// RouteInfo names a matched request without exposing client path segments.
type RouteInfo struct {
	Pattern   string
	Operation string
	Stream    bool // sends content or events for as long as the client reads
	Routine   bool // content, health, problems, what goes on now, the state of the database copy: players, probes, mounts and open pages send it all the time
}

// RouteResolver maps a request to the generated route template and operation.
type RouteResolver interface {
	Route(method string, u *url.URL) (RouteInfo, bool)
}

// Server exposes the generated route table alongside the finished handler.
type Server struct {
	http.Handler
	routes *gen.Server
}

// Route resolves u through the generated router. The /api prefix is stripped
// here because routeApplication strips it only after the access logger runs.
func (s *Server) Route(method string, u *url.URL) (RouteInfo, bool) {
	if s == nil || s.routes == nil || u == nil {
		return RouteInfo{}, false
	}
	target := *u
	target.Path = strings.TrimPrefix(target.Path, "/api")
	if target.RawPath != "" {
		target.RawPath = strings.TrimPrefix(target.RawPath, "/api")
	}
	route, ok := s.routes.FindPath(method, &target)
	if !ok {
		return RouteInfo{}, false
	}
	info := RouteInfo{Pattern: route.PathPattern(), Operation: route.Name()}
	switch info.Operation {
	case gen.StreamEventsOperation, gen.DownloadDatabaseCopyOperation:
		info.Stream = true
	case gen.DownloadFileOperation, gen.DownloadFileLegacyOperation,
		gen.DownloadPublicShareOperation, gen.DownloadPublicShareLegacyOperation,
		gen.DownloadPublicShareFileOperation, gen.DownloadPublicShareFileLegacyOperation:
		info.Stream, info.Routine = true, true
	case gen.HeadFileOperation, gen.HeadFileLegacyOperation,
		gen.HeadPublicShareOperation, gen.HeadPublicShareLegacyOperation,
		gen.HeadPublicShareFileOperation, gen.HeadPublicShareFileLegacyOperation,
		gen.HealthLiveOperation, gen.HealthReadyOperation, gen.ListProblemsOperation,
		gen.GetDatabaseCopyOperation, gen.GetNowOperation, gen.PutClientStatusOperation:
		info.Routine = true
	}
	return info, true
}
