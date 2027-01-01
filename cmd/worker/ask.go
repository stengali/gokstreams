package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/stengali/gokstreams"
)

// answer tells the current total of a key. If another worker has it, this one
// asks there, once.
func answer(app *gokstreams.App) http.Handler {
	cl := &http.Client{Timeout: 2 * time.Second}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /total", func(w http.ResponseWriter, r *http.Request) {
		key := r.FormValue("key")
		var total []byte
		err := app.View([]byte(key), func(v *gokstreams.View) (err error) {
			total, err = v.Get("totals", []byte(key))
			return
		})
		var moved *gokstreams.NotHere
		if errors.As(err, &moved) && moved.Endpoint != "" && r.FormValue("asked") == "" {
			resp, err := cl.Get(fmt.Sprintf("http://%s/total?asked=1&key=%s", moved.Endpoint, url.QueryEscape(key)))
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("Passed-On", "1")
			w.WriteHeader(resp.StatusCode)
			io.Copy(w, resp.Body)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write(total)
	})
	return mux
}
