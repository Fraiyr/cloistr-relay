package management

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"

	"github.com/fiatjaf/khatru"
	"github.com/nbd-wtf/go-nostr/nip11"
)

// ForConsole lets pages of origins, and no others, call next from a browser. It
// answers the browser's question beforehand (preflight) itself: that one cannot be
// signed. What next answers says whom it is for too, errors included.
//
// It gives nobody any right: each request still has to be signed by an admin.
func ForConsole(origins []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		known := slices.Contains(origins, origin)
		if known {
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
		if r.Method == http.MethodOptions {
			if !known {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Max-Age", "600")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// CheckOrigins says whether origins are whole origins, such as
// https://admin.example.org: no "*", no path, no slash at the end.
func CheckOrigins(origins []string) error {
	for _, origin := range origins {
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" || origin != u.Scheme+"://"+u.Host || u.Scheme != "https" && u.Scheme != "http" {
			return fmt.Errorf("%q is not an origin like https://admin.example.org", origin)
		}
	}
	return nil
}

// RegisterSettings shows the name, description and icon that an admin has set in the
// relay's own information (NIP-11), in place of the configured ones.
func RegisterSettings(relay *khatru.Relay, store *Store) {
	relay.OverwriteRelayInformation = append(relay.OverwriteRelayInformation, func(_ context.Context, _ *http.Request, info nip11.RelayInformationDocument) nip11.RelayInformationDocument {
		settings := store.access().settings
		for key, field := range map[string]*string{"relay_name": &info.Name, "relay_description": &info.Description, "relay_icon": &info.Icon} {
			if value := settings[key]; value != "" {
				*field = value
			}
		}
		return info
	})
}
