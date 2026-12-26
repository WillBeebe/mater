package checkpoint_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/pgwire/auth"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/pg"
)

// TestPostgreSQLIntegration runs both pgwire/cas conformance and Mater's
// FencedCheckpoints conformance against an operator-supplied disposable
// PostgreSQL test instance. It NEVER imports pgwire/driver or database/sql.
//
// When MATER_TEST_PG_ADDR is unset, this test skips explicitly so the
// PostgreSQL backend remains marked UNQUALIFIED (WAL conformance does NOT
// establish PostgreSQL parity).
func TestPostgreSQLIntegration(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("MATER_TEST_PG_ADDR"))
	if addr == "" {
		t.Skip("UNQUALIFIED: live PostgreSQL backend not exercised (set MATER_TEST_PG_ADDR to an approved disposable test instance; WAL conformance does not establish PostgreSQL parity)")
	}
	user := strings.TrimSpace(os.Getenv("MATER_TEST_PG_USER"))
	if user == "" {
		user = "postgres"
	}
	password := os.Getenv("MATER_TEST_PG_PASSWORD")
	database := strings.TrimSpace(os.Getenv("MATER_TEST_PG_DATABASE"))
	if database == "" {
		database = "postgres"
	}
	sslMode := auth.SSLMode(strings.TrimSpace(os.Getenv("MATER_TEST_PG_SSLMODE")))
	if sslMode == "" {
		sslMode = auth.SSLDisable
	}

	openFreshTable := func(t *testing.T) cas.Store {
		t.Helper()
		var suffix [6]byte
		if _, err := rand.Read(suffix[:]); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		table := "mater_test_cas_" + hex.EncodeToString(suffix[:])
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		s, err := pg.Open(ctx, pg.Config{
			Addr:     addr,
			User:     user,
			Password: password,
			Database: database,
			Table:    table,
			SSLMode:  sslMode,
		})
		if err != nil {
			t.Fatalf("pg.Open(%s): %v", table, err)
		}
		if err := s.EnsureSchema(ctx); err != nil {
			_ = s.Close()
			t.Fatalf("pg.EnsureSchema(%s): %v", table, err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}

	t.Run("PGWireCASConformance", func(t *testing.T) {
		cas.RunStoreConformance(t, openFreshTable)
	})
	t.Run("MaterFencedCheckpointsConformance", func(t *testing.T) {
		contracttest.FencedCheckpoints(t, contracttest.CheckpointHarness{
			OpenStore: openFreshTable,
		})
	})
}
