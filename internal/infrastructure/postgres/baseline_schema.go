package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
)

// baselineSchemaDigest compares transferred table contracts without tying a snapshot to a database/schema name.
func baselineSchemaDigest(ctx context.Context, conn *pgx.Conn, schema string, kinds []string) (string, error) {
	snapshot, err := snapshotTables(ctx, conn, schema, kinds)
	if err != nil {
		return "", err
	}
	if len(snapshot.Columns) != len(kinds) {
		return "", errors.New("snapshot business schema is incomplete")
	}
	var enums []byte
	if err := conn.QueryRow(ctx, `SELECT coalesce(jsonb_agg(jsonb_build_object('table',c.relname,'column',a.attname,'labels',(
 SELECT jsonb_agg(e.enumlabel ORDER BY e.enumsortorder) FROM pg_enum e WHERE e.enumtypid=a.atttypid)) ORDER BY c.relname,a.attname),'[]')
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_attribute a ON a.attrelid=c.oid JOIN pg_type t ON t.oid=a.atttypid
 WHERE n.nspname=$1 AND c.relname=ANY($2) AND a.attnum>0 AND NOT a.attisdropped AND t.typtype='e'`, schema, kinds).Scan(&enums); err != nil {
		return "", err
	}
	value := struct {
		Columns     map[string]json.RawMessage
		Constraints map[string]string
		Enums       json.RawMessage
	}{snapshot.Columns, snapshot.Constraints, enums}
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	normalized := strings.ReplaceAll(string(raw), schema+".", "")
	normalized = strings.ReplaceAll(normalized, strings.ReplaceAll(pgx.Identifier{schema}.Sanitize(), `"`, `\"`)+".", "")
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:]), nil
}

// baselineRelations loads only actual same-schema, single-ID prerequisites; unsupported graphs fail visibly.
func baselineRelations(ctx context.Context, tx pgx.Tx, schema string, kinds []string) ([]applyRelation, error) {
	rows, err := tx.Query(ctx, `SELECT child.relname,a.attname,parent.relname,b.attname,cardinality(f.conkey),pn.nspname
 FROM pg_constraint f JOIN pg_class child ON child.oid=f.conrelid JOIN pg_namespace n ON n.oid=child.relnamespace
 JOIN pg_class parent ON parent.oid=f.confrelid JOIN pg_namespace pn ON pn.oid=parent.relnamespace
 JOIN pg_attribute a ON a.attrelid=child.oid AND a.attnum=f.conkey[1] JOIN pg_attribute b ON b.attrelid=parent.oid AND b.attnum=f.confkey[1]
 WHERE f.contype='f' AND n.nspname=$1 AND child.relname=ANY($2) ORDER BY child.relname,a.attname`, schema, kinds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []applyRelation{}
	for rows.Next() {
		var relation applyRelation
		var parentColumn, parentSchema string
		var count int
		if err := rows.Scan(&relation.child, &relation.column, &relation.parent, &parentColumn, &count, &parentSchema); err != nil {
			return nil, err
		}
		if count != 1 || parentColumn != "id" || parentSchema != schema {
			return nil, errors.New("unsupported snapshot foreign key")
		}
		result = append(result, relation)
	}
	return result, rows.Err()
}
