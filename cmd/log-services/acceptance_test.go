package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

// Step 12 acceptance: five real `serve` processes (A1, A2, C1, C2, cloud), each with its own service and scoring
// schema built from the real business migrations, configured only through the management API. C1 and C2 have no
// direct route; they exchange changes through the cloud. Opt in with LOG_SERVICE_ACCEPTANCE=1.

const (
	catalogScope = "00000000000000000000000000"
	acceptActor  = "01M80TQZZWD6H6T8Q3KF7XHY36"
	acceptRole   = "01M80TQZZWD6H6T8Q3KF7XHY37"
)

type acceptNode struct {
	name, id      string
	caps          []string
	roles         map[string]string
	svc, scr      string
	mgmt, peer    int
	token         string
	cmd           *exec.Cmd
	output        *lockedBuffer
	revisions     map[string]string
	activatedPull map[string]bool
}

// lockedBuffer collects process output for failure diagnostics.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *lockedBuffer) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.buf.String() }

// acceptance holds shared connection settings and the running topology.
type acceptance struct {
	t      *testing.T
	ctx    context.Context
	pool   *pgxpool.Pool
	values map[string]string
	binary string
	nodes  map[string]*acceptNode
	event  string
}

func TestMultiNodeAcceptance(t *testing.T) {
	if os.Getenv("LOG_SERVICE_ACCEPTANCE") != "1" || os.Getenv("LOG_SERVICE_TEST_ENV_FILE") == "" {
		t.Skip("set LOG_SERVICE_ACCEPTANCE=1 and LOG_SERVICE_TEST_ENV_FILE to run the multi-node acceptance")
	}
	a := newAcceptance(t)
	a.start()
	a.configure()
	a.exercise()
}

// newAcceptance builds the executable and prepares disposable schemas for every node.
func newAcceptance(t *testing.T) *acceptance {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	file, _ := filepath.Abs(os.Getenv("LOG_SERVICE_TEST_ENV_FILE"))
	values, err := godotenv.Read(file)
	if err != nil {
		t.Fatal(err)
	}
	if values["LOG_SERVICE_DB_HOST"] != "127.0.0.1" && values["LOG_SERVICE_DB_HOST"] != "localhost" {
		t.Fatal("acceptance requires local PostgreSQL")
	}
	pool, err := pgxpool.New(ctx, fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", values["LOG_SERVICE_DB_USER"], values["LOG_SERVICE_DB_PASSWORD"], values["LOG_SERVICE_DB_HOST"], portOr(values["LOG_SERVICE_DB_PORT"]), values["LOG_SERVICE_DB_NAME"]))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	binary := filepath.Join(t.TempDir(), "log-services")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	a := &acceptance{t: t, ctx: ctx, pool: pool, values: values, binary: binary, nodes: map[string]*acceptNode{}, event: "01M80TQZZWD6H6T8Q3KF7XHY40"}
	suffix := randomHex(4)
	specs := []struct {
		name, id string
		caps     []string
		roles    map[string]string
	}{
		{"A1", "01M80TQZZWD6H6T8Q3KF7XHY41", []string{"arena"}, map[string]string{"APPLY": "true", "FORWARD": "true"}},
		{"A2", "01M80TQZZWD6H6T8Q3KF7XHY42", []string{"arena"}, map[string]string{"APPLY": "true", "FORWARD": "true"}},
		{"C1", "01M80TQZZWD6H6T8Q3KF7XHY43", []string{"centralized"}, map[string]string{"APPLY": "true", "FORWARD": "true", "PULL": "true", "SNAPSHOT": "true"}},
		{"C2", "01M80TQZZWD6H6T8Q3KF7XHY44", []string{"centralized"}, map[string]string{"APPLY": "true", "FORWARD": "true", "PULL": "true", "SNAPSHOT": "true"}},
		{"CL", "01M80TQZZWD6H6T8Q3KF7XHY45", []string{"cloud"}, map[string]string{"APPLY": "true", "CLOUD": "true", "SNAPSHOT": "true"}},
	}
	migrations := filepath.Join("..", "..", "..", "webadmin", "server", "src", "database", "postgres", "migrations")
	entries, err := os.ReadDir(migrations)
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, spec := range specs {
		n := &acceptNode{name: spec.name, id: spec.id, caps: spec.caps, roles: spec.roles, svc: "acc_svc_" + strings.ToLower(spec.name) + "_" + suffix,
			scr: "acc_scr_" + strings.ToLower(spec.name) + "_" + suffix, mgmt: freePort(t), peer: freePort(t), token: strings.Repeat("t", 48),
			output: &lockedBuffer{}, revisions: map[string]string{}, activatedPull: map[string]bool{}}
		a.nodes[spec.name] = n
		for _, schema := range []string{n.svc, n.scr} {
			if _, err := pool.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
				t.Fatal(err)
			}
			schema := schema
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
				defer stop()
				_, _ = pool.Exec(cleanup, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
			})
		}
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			sql, err := os.ReadFile(filepath.Join(migrations, entry.Name(), "migration.sql"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec(ctx, "SET search_path TO "+pgx.Identifier{n.scr}.Sanitize()+";"+strings.ReplaceAll(string(sql), `"public"`, `"`+n.scr+`"`)); err != nil {
				t.Fatalf("%s migration %s: %v", n.name, entry.Name(), err)
			}
		}
		// The same operator account exists on every installation; peer payloads never create accounts.
		if _, err := conn.Exec(ctx, fmt.Sprintf(`SET search_path TO %s; INSERT INTO roles(id,name,level) VALUES('%s','Operator',1); INSERT INTO users(id,name,username,password,roles_id) VALUES('%s','Operator','operator','x','%s')`,
			pgx.Identifier{n.scr}.Sanitize(), acceptRole, acceptActor, acceptRole)); err != nil {
			t.Fatal(err)
		}
		conn.Release()
	}
	return a
}

// start launches every node with its role preset and waits for its management API.
func (a *acceptance) start() {
	for _, name := range []string{"A1", "A2", "C1", "C2", "CL"} {
		a.launch(a.nodes[name])
	}
}

// launch starts (or restarts) one node process.
func (a *acceptance) launch(n *acceptNode) {
	t := a.t
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	set := func(key, value string) { env = append(env, key+"="+value) }
	for _, key := range []string{"HOST", "PORT", "NAME", "USER", "PASSWORD", "SSLMODE"} {
		set("LOG_SERVICE_DB_"+key, a.values["LOG_SERVICE_DB_"+key])
		set("LOG_SERVICE_SOURCE_DB_"+key, a.values["LOG_SERVICE_DB_"+key])
	}
	set("LOG_SERVICE_DB_SCHEMA", n.svc)
	set("LOG_SERVICE_SOURCE_DB_SCHEMA", n.scr)
	set("LOG_SERVICE_DB_MAX_CONNECTIONS", "4")
	set("LOG_SERVICE_HTTP_ADDRESS", "127.0.0.1:"+strconv.Itoa(n.mgmt))
	set("LOG_SERVICE_API_TOKEN", n.token)
	set("LOG_SERVICE_SOURCE_ID", n.id)
	set("LOG_SERVICE_ENCRYPTION_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)))
	set("LOG_SERVICE_PEER_ENABLED", "true")
	set("LOG_SERVICE_PEER_HTTP_ADDRESS", "127.0.0.1:"+strconv.Itoa(n.peer))
	set("LOG_SERVICE_PEER_ALLOW_HTTP", "true")
	for role, value := range n.roles {
		key := "LOG_SERVICE_PEER_" + role + "_ENABLED"
		set(key, value)
	}
	n.cmd = exec.Command(a.binary, "serve")
	n.cmd.Env = env
	n.cmd.Stdout, n.cmd.Stderr = n.output, n.output
	if err := n.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	cmd := n.cmd
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })
	a.until(n.name+" management ready", 60*time.Second, func() bool { status, _ := a.call(n, "GET", "/v1/status", nil); return status == 200 })
	if status, body := a.call(n, "PUT", "/v1/control", map[string]bool{"enabled": true}); status != 200 {
		t.Fatalf("%s enable processing: %d %s", n.name, status, body)
	}
}

// stop terminates one node process (simulated outage).
func (a *acceptance) stop(n *acceptNode) {
	_ = n.cmd.Process.Kill()
	_, _ = n.cmd.Process.Wait()
}

// configure runs the documented operator sequence on every installation through the management API.
func (a *acceptance) configure() {
	n := a.nodes
	all := []string{}
	for _, node := range n {
		all = append(all, node.id)
	}
	sort.Strings(all)
	for _, node := range n {
		a.must(node, "PUT", "/v1/peers/node", map[string]any{"name": node.name, "capabilities": node.caps, "base_revision_id": ""})
	}
	pairs := [][2]string{{"A1", "C1"}, {"A2", "C1"}, {"C1", "CL"}, {"C2", "CL"}}
	for _, pair := range pairs {
		for _, dir := range [][2]*acceptNode{{n[pair[0]], n[pair[1]]}, {n[pair[1]], n[pair[0]]}} {
			from, to := dir[0], dir[1]
			view := a.must(from, "POST", "/v1/peers", map[string]any{"id": to.id, "name": to.name, "capabilities": to.caps, "endpoint": "http://127.0.0.1:" + strconv.Itoa(to.peer),
				"event_ids": []string{catalogScope, a.event}, "origin_node_ids": all, "token": "", "use_stored_token": false, "base_revision_id": ""})
			from.revisions[to.id] = view["revision_id"].(string)
		}
	}
	for _, pair := range pairs {
		for _, dir := range [][2]*acceptNode{{n[pair[0]], n[pair[1]]}, {n[pair[1]], n[pair[0]]}} {
			from, to := dir[0], dir[1]
			credential := a.must(to, "POST", "/v1/peers/"+from.id+"/credential", map[string]bool{"confirmed": true})
			view := a.must(from, "POST", "/v1/peers", map[string]any{"id": to.id, "name": to.name, "capabilities": to.caps, "endpoint": "http://127.0.0.1:" + strconv.Itoa(to.peer),
				"event_ids": []string{catalogScope, a.event}, "origin_node_ids": all, "token": credential["token"], "use_stored_token": false, "base_revision_id": from.revisions[to.id]})
			from.revisions[to.id] = view["revision_id"].(string)
		}
	}
	for _, node := range n {
		a.until(node.name+" scoring metadata v5", 60*time.Second, func() bool {
			_, body := a.call(node, "GET", "/v1/peers/mode", nil)
			return strings.Contains(string(body), `"installed":true`)
		})
		a.must(node, "POST", "/v1/peers/authorities", map[string]any{"scope_id": catalogScope, "owner_node_id": n["C1"].id})
		a.must(node, "POST", "/v1/peers/mode/enable", map[string]bool{"confirmed": true})
	}
	// LAN first, then the cloud's subscriptions, then the centralized pulls with the generation the cloud reported.
	activate := func(from, to *acceptNode, generation any) map[string]any {
		return a.must(from, "POST", "/v1/peers/"+to.id+"/activate", map[string]any{"revision_id": from.revisions[to.id], "cloud_generation": generation, "confirmed": true})
	}
	for _, pair := range [][2]string{{"A1", "C1"}, {"C1", "A1"}, {"A2", "C1"}, {"C1", "A2"}} {
		activate(n[pair[0]], n[pair[1]], nil)
	}
	generations := map[string]any{}
	for _, central := range []string{"C1", "C2"} {
		result := activate(n["CL"], n[central], nil)
		generations[central] = result["subscription_generation"]
	}
	for _, central := range []string{"C1", "C2"} {
		activate(n[central], n["CL"], generations[central])
	}
	a.t.Logf("topology configured and activated through the management API (cloud generations %v)", generations)
}

// exercise writes on different owners and verifies propagation, fencing, outage recovery and resources.
func (a *acceptance) exercise() {
	n := a.nodes
	ids := func() string { return "01M8" + strings.ToUpper(randomHex(11))[:22] }
	cat, age, weight, athlete, contingent, red, blue, match := ids(), ids(), ids(), ids(), ids(), ids(), ids(), ids()
	c1 := n["C1"]
	writes := []struct{ table, id, sql string }{
		{"events", a.event, fmt.Sprintf(`INSERT INTO events(id,external_id,name,arena) VALUES('%s','%s','Acceptance',2)`, a.event, a.event)},
		{"category", cat, fmt.Sprintf(`INSERT INTO category(id,external_id,name,min_athlete,max_athlete,code) VALUES('%s','%s','Fight',1,1,'tanding')`, cat, cat)},
		{"age_group", age, fmt.Sprintf(`INSERT INTO age_group(id,external_id,name) VALUES('%s','%s','Adult')`, age, age)},
		{"weight", weight, fmt.Sprintf(`INSERT INTO weight(id,external_id,category_id,age_group_id) VALUES('%s','%s','%s','%s')`, weight, weight, cat, age)},
		{"athletes", athlete, fmt.Sprintf(`INSERT INTO athletes(id,national_id,name,gender) VALUES('%s','1','Athlete',1)`, athlete)},
		{"contingent", contingent, fmt.Sprintf(`INSERT INTO contingent(id,external_id,events_id,name) VALUES('%s','%s','%s','Team')`, contingent, contingent, a.event)},
		{"participant_team", red, fmt.Sprintf(`INSERT INTO participant_team(id,weight_id,contingent_id,events_id) VALUES('%s','%s','%s','%s')`, red, weight, contingent, a.event)},
		{"participant_team", blue, fmt.Sprintf(`INSERT INTO participant_team(id,weight_id,contingent_id,events_id) VALUES('%s','%s','%s','%s')`, blue, weight, contingent, a.event)},
		{"match_schedule", match, fmt.Sprintf(`INSERT INTO match_schedule(id,events_id,weight_id,pool,round,qualification,arena,red_corner,blue_corner,created_at,updated_at,created_by,updated_by) VALUES('%s','%s','%s',1,1,'final',1,'%s','%s',0,0,'%s','%s')`, match, a.event, weight, red, blue, acceptActor, acceptActor)},
	}
	started := time.Now()
	for _, w := range writes {
		if err := a.audited(c1, "planning", w.table, w.id, w.sql); err != nil {
			a.t.Fatalf("C1 write %s: %v\n%s", w.table, err, c1.output.String())
		}
	}
	for _, name := range []string{"A1", "A2", "CL", "C2"} {
		a.until(name+" received C1 planning data", 3*time.Minute, func() bool { return a.count(n[name], "match_schedule", match) == 1 })
	}
	a.t.Logf("C1 -> A1/A2 (LAN) and C1 -> cloud -> C2: %s", time.Since(started).Round(time.Millisecond))

	// Fenced delegation of arena 1 to A1: current owner first, then everyone else with its fence.
	fence := a.must(c1, "POST", "/v1/peers/authorities/execution", map[string]any{"event_id": a.event, "arena": 1, "owner_node_id": n["A1"].id, "expected_epoch": 1, "fence_sequence": nil, "confirmed": true})["fence_sequence"]
	for _, name := range []string{"A1", "A2", "CL", "C2"} {
		node := n[name]
		a.until(name+" transfer after fence", 2*time.Minute, func() bool {
			status, _ := a.call(node, "POST", "/v1/peers/authorities/execution", map[string]any{"event_id": a.event, "arena": 1, "owner_node_id": n["A1"].id, "expected_epoch": 1, "fence_sequence": fence, "confirmed": true})
			return status == 200
		})
	}
	if err := a.audited(c1, "execution", "match_schedule", match, fmt.Sprintf(`UPDATE match_schedule SET status='running' WHERE id='%s'`, match)); err == nil || !strings.Contains(err.Error(), "42501") {
		a.t.Fatalf("fenced former owner kept execution authority: %v", err)
	}
	score := ids()
	started = time.Now()
	if err := a.audited(n["A1"], "execution", "scores", score, fmt.Sprintf(`INSERT INTO scores(id,score_type,score,match_schedule_id,participant_team_id,created_at,created_by) VALUES('%s','punch','1','%s','%s',0,'%s')`, score, match, red, acceptActor)); err != nil {
		a.t.Fatalf("A1 execution write: %v\n%s", err, n["A1"].output.String())
	}
	for _, name := range []string{"C1", "A2", "CL", "C2"} {
		a.until(name+" received A1 execution data", 3*time.Minute, func() bool { return a.count(n[name], "scores", score) == 1 })
	}
	a.t.Logf("A1 -> C1 -> A2 and A1 -> C1 -> cloud -> C2 after delegation: %s", time.Since(started).Round(time.Millisecond))

	// Outage: A2 offline while C1 writes 200 transactions; measure catch-up after restart.
	a2 := n["A2"]
	a.stop(a2)
	backlog := make([]string, 200)
	started = time.Now()
	for i := range backlog {
		backlog[i] = ids()
		if err := a.audited(c1, "planning", "contingent", backlog[i], fmt.Sprintf(`INSERT INTO contingent(id,external_id,events_id,name) VALUES('%s','%s','%s','Backlog %d')`, backlog[i], backlog[i], a.event, i)); err != nil {
			a.t.Fatal(err)
		}
	}
	a.t.Logf("C1 wrote 200 guarded transactions while A2 was offline: %s", time.Since(started).Round(time.Millisecond))
	a.launch(a2)
	started = time.Now()
	latencies := []time.Duration{}
	a.until("A2 drained its backlog", 5*time.Minute, func() bool {
		begin := time.Now()
		a.call(a2, "GET", "/v1/status", nil)
		latencies = append(latencies, time.Since(begin))
		return a.countPrefix(a2, "contingent", "Backlog") == len(backlog)
	})
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	a.t.Logf("A2 drained 200 groups after restart in %s; management status p50=%s max=%s over %d probes",
		time.Since(started).Round(time.Millisecond), latencies[len(latencies)/2].Round(time.Millisecond), latencies[len(latencies)-1].Round(time.Millisecond), len(latencies))
	for _, name := range []string{"C2", "CL"} {
		a.until(name+" received the backlog", 5*time.Minute, func() bool { return a.countPrefix(n[name], "contingent", "Backlog") == len(backlog) })
	}

	// Restart C1 (crash recovery): no duplicates and continued delivery.
	a.stop(c1)
	a.launch(c1)
	final := ids()
	if err := a.audited(c1, "planning", "contingent", final, fmt.Sprintf(`INSERT INTO contingent(id,external_id,events_id,name) VALUES('%s','%s','%s','After restart')`, final, final, a.event)); err != nil {
		a.t.Fatal(err)
	}
	for _, name := range []string{"A1", "A2", "CL", "C2"} {
		a.until(name+" received after C1 restart", 3*time.Minute, func() bool { return a.count(n[name], "contingent", final) == 1 })
		if got := a.countPrefix(n[name], "contingent", ""); got != 1+len(backlog)+1 {
			a.t.Fatalf("%s has %d contingents, want %d (duplicates or loss)", name, got, len(backlog)+2)
		}
	}
	a.resources()
}

// resources reports process memory and database connection use for the 3 GB target.
func (a *acceptance) resources() {
	total := 0
	for _, name := range []string{"A1", "A2", "C1", "C2", "CL"} {
		n := a.nodes[name]
		out, _ := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(n.cmd.Process.Pid)).Output()
		kb, _ := strconv.Atoi(strings.TrimSpace(string(out)))
		total += kb
		a.t.Logf("%s RSS %.1f MiB", name, float64(kb)/1024)
	}
	var connections int
	if err := a.pool.QueryRow(a.ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name='log-services'").Scan(&connections); err != nil {
		a.t.Fatal(err)
	}
	a.t.Logf("five processes: %.1f MiB RSS total, %d PostgreSQL connections (%.1f per process)", float64(total)/1024, connections, float64(connections)/5)
}

// audited performs one guarded business write with its success audit in the same transaction.
func (a *acceptance) audited(n *acceptNode, intent, table, id, statement string) error {
	tx, err := a.pool.Begin(a.ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, sql := range []string{"SET LOCAL search_path TO " + pgx.Identifier{n.scr}.Sanitize(), "SELECT pg_advisory_xact_lock(684261935)", "SELECT set_config('log_service.peer_intent','" + intent + "',true)", statement} {
		if _, err := tx.Exec(a.ctx, sql); err != nil {
			return err
		}
	}
	operation := "create"
	if strings.HasPrefix(statement, "UPDATE") {
		operation = "update"
	}
	// Schema-qualified so the cached prepared statement never reuses another node's enum types.
	if _, err := tx.Exec(a.ctx, `INSERT INTO `+pgx.Identifier{n.scr, "logs"}.Sanitize()+`(id,operation,status,data,reference_table,reference_column,reference_value,created_at) VALUES($1,$2::text::`+pgx.Identifier{n.scr, "LogOperation"}.Sanitize()+`,'success','{}',$3,'id',$4,0)`,
		"01M8"+strings.ToUpper(randomHex(11))[:22], operation, table, id); err != nil {
		return err
	}
	return tx.Commit(a.ctx)
}

// count reports whether a row exists on a node's scoring schema.
func (a *acceptance) count(n *acceptNode, table, id string) int {
	var count int
	_ = a.pool.QueryRow(a.ctx, "SELECT count(*) FROM "+pgx.Identifier{n.scr, table}.Sanitize()+" WHERE id=$1", id).Scan(&count)
	return count
}

// countPrefix counts contingents whose name starts with a prefix.
func (a *acceptance) countPrefix(n *acceptNode, table, prefix string) int {
	var count int
	_ = a.pool.QueryRow(a.ctx, "SELECT count(*) FROM "+pgx.Identifier{n.scr, table}.Sanitize()+" WHERE name LIKE $1", prefix+"%").Scan(&count)
	return count
}

// call issues one private management request with the node's bearer token and the operator identity.
func (a *acceptance) call(n *acceptNode, method, path string, body any) (int, []byte) {
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	request, _ := http.NewRequestWithContext(a.ctx, method, "http://127.0.0.1:"+strconv.Itoa(n.mgmt)+path, reader)
	request.Header.Set("Authorization", "Bearer "+n.token)
	request.Header.Set("X-Actor-ID", acceptActor)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer response.Body.Close()
	raw, _ := io.ReadAll(response.Body)
	return response.StatusCode, raw
}

// must requires a successful management call and decodes its object response.
func (a *acceptance) must(n *acceptNode, method, path string, body any) map[string]any {
	status, raw := a.call(n, method, path, body)
	if status != 200 {
		a.t.Fatalf("%s %s %s: %d %s\n--- %s output ---\n%s", n.name, method, path, status, raw, n.name, tail(n.output.String(), 3000))
	}
	result := map[string]any{}
	_ = json.Unmarshal(raw, &result)
	return result
}

// until polls a condition with a bounded wait and prints node logs on timeout.
func (a *acceptance) until(what string, limit time.Duration, condition func() bool) {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	logs := ""
	for _, name := range []string{"A1", "A2", "C1", "C2", "CL"} {
		logs += "\n--- " + name + " ---\n" + tail(a.nodes[name].output.String(), 1500)
	}
	a.t.Fatalf("timed out waiting for %s%s", what, logs)
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

func freePort(t *testing.T) int {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func randomHex(n int) string {
	buf := make([]byte, n)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

func portOr(port string) string {
	if port == "" {
		return "5432"
	}
	return port
}
