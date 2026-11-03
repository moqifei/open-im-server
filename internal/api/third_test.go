package api

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestSetURLPrefixUsesConfiguredDomain(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "http://10.150.1.148:10002/object/upload", nil)
	c.Request.Header.Set("X-Request-Api", "http://10.150.1.148:10002")

	var prefix string
	if err := setURLPrefix(c, &prefix, "http://openimserver.oa.bx:10002/"); err != nil {
		t.Fatal(err)
	}
	if want := "http://openimserver.oa.bx:10002/object/"; prefix != want {
		t.Fatalf("prefix = %q, want %q", prefix, want)
	}
}

func TestSetURLPrefixUsesConfiguredIP(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "http://10.150.1.148:10002/object/upload", nil)

	var prefix string
	if err := setURLPrefix(c, &prefix, "http://10.150.1.148:10002"); err != nil {
		t.Fatal(err)
	}
	if want := "http://10.150.1.148:10002/object/"; prefix != want {
		t.Fatalf("prefix = %q, want %q", prefix, want)
	}
}
