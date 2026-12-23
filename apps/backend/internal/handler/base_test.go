package handler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/assert"
)

type echoRequest struct {
	Name string `json:"name"`
	Note string `json:"note"`
}

func (*echoRequest) Validate() error { return nil }

// The boilerplate bound every request into one shared object. Run with -race, this fails on that code;
// without -race it still sees another caller's name or a left-over note.
func TestHandleGivesEachRequestItsOwnObject(t *testing.T) {
	e := echo.New()
	e.POST("/", Handle(http.StatusOK, func(_ echo.Context, r *echoRequest) (*echoRequest, error) { return r, nil }))
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			body, want := fmt.Sprintf(`{"name":"n%d"}`, i), fmt.Sprintf(`{"name":"n%d","note":""}`, i)
			if i%2 == 0 {
				body = fmt.Sprintf(`{"name":"n%d","note":"private"}`, i)
				want = body
			}
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
			req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)
			assert.JSONEq(t, want, rec.Body.String())
		})
	}
	wg.Wait()
}
