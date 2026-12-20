// Native ClickHouse writer preflight. Input and output are private pipes to the root staging helper.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

type request struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Database string `json:"database"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type evidence struct {
	Tables      map[string]map[string]string `json:"tables"`
	Grants      []string                     `json:"grants"`
	AsyncInsert bool                         `json:"asyncInsert"`
}

var tables = []string{"otel_traces", "otel_logs", "otel_metrics_gauge", "otel_metrics_sum", "otel_metrics_histogram", "otel_metrics_exponential_histogram", "otel_metrics_summary"}
var dns = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`)
var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z_0-9]{0,62}$`)

func validHost(host string) bool {
	return len(host) <= 253 && dns.MatchString(host)
}

func inspect(input request) (evidence, error) {
	var out evidence
	if !validHost(input.Host) || input.Port != 9440 || !identifier.MatchString(input.Database) ||
		strings.TrimSpace(input.Username) == "" || strings.TrimSpace(input.Password) == "" ||
		os.Getenv("SSL_CERT_FILE") != "" || os.Getenv("SSL_CERT_DIR") != "" {
		return out, errors.New("invalid preflight binding")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	db := clickhouse.OpenDB(&clickhouse.Options{
		Addr:     []string{input.Host + ":9440"},
		Auth:     clickhouse.Auth{Database: input.Database, Username: input.Username, Password: input.Password},
		Protocol: clickhouse.Native, TLS: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: input.Host},
		DialTimeout: 3 * time.Second,
	})
	defer db.Close()
	db.SetMaxOpenConns(1)
	var async uint8
	if err := db.QueryRowContext(ctx, "SELECT toUInt8(getSetting('async_insert'))").Scan(&async); err != nil {
		return out, err
	}
	out.AsyncInsert = async != 0
	grants, err := db.QueryContext(ctx, "SHOW GRANTS")
	if err != nil {
		return out, err
	}
	for grants.Next() {
		var grant string
		if err = grants.Scan(&grant); err != nil {
			return out, err
		}
		if len(out.Grants) > 64 || len(grant) > 4096 {
			return out, errors.New("unbounded grants")
		}
		out.Grants = append(out.Grants, grant)
	}
	if err = grants.Err(); err != nil {
		return out, err
	}
	out.Tables = make(map[string]map[string]string)
	for _, table := range tables {
		rows, err := db.QueryContext(ctx, "DESC TABLE `"+input.Database+"`.`"+table+"`")
		if err != nil {
			return out, err
		}
		columns, err := rows.Columns()
		if err != nil || len(columns) < 2 || columns[0] != "name" || columns[1] != "type" {
			return out, errors.New("invalid description")
		}
		values := make([]any, len(columns))
		for i := range values {
			values[i] = new(any)
		}
		var name, kind string
		values[0], values[1] = &name, &kind
		definition := make(map[string]string)
		for rows.Next() {
			if err = rows.Scan(values...); err != nil {
				return out, err
			}
			if _, duplicate := definition[name]; duplicate || len(definition) > 128 {
				return out, errors.New("unexpected columns")
			}
			definition[name] = kind
		}
		if err = rows.Err(); err != nil {
			return out, err
		}
		out.Tables[table] = definition
	}
	return out, nil
}

func main() {
	var args request
	decoder := json.NewDecoder(io.LimitReader(os.Stdin, 16384))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&args) != nil || decoder.Decode(new(any)) != io.EOF {
		os.Exit(2)
	}
	proof, err := inspect(args)
	if err != nil {
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(proof) != nil {
		os.Exit(1)
	}
}
