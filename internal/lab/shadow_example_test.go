package lab

import (
	"errors"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/config"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
)

// shadowDir holds the staging shadow example (phase 19).
var shadowDir = filepath.Join("..", "..", "examples", "staging-shadow")

// Shadow block markers: a line whose trimmed text starts with one opens
// or closes a block that deleting restores the configuration before the
// shadow.
const (
	shadowOpen  = "# >>> htad-shadow"
	shadowClose = "# <<< htad-shadow"
)

// splitShadow returns doc without its shadow blocks (markers included)
// and the blocks' lines, one slice per block. Blocks must be closed and
// not nested.
func splitShadow(doc string) (base string, blocks [][]string, err error) {
	var b strings.Builder
	var cur []string
	in := false
	for _, line := range strings.SplitAfter(doc, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, shadowOpen):
			if in {
				return "", nil, errors.New("nested shadow block")
			}
			in, cur = true, nil
		case strings.HasPrefix(trimmed, shadowClose):
			if !in {
				return "", nil, errors.New("shadow block closed without opening")
			}
			in, blocks = false, append(blocks, cur)
		case in:
			cur = append(cur, strings.TrimSuffix(line, "\n"))
		default:
			b.WriteString(line)
		}
	}
	if in {
		return "", nil, errors.New("unclosed shadow block")
	}
	return b.String(), blocks, nil
}

// shadowLine lists the only directives a shadow block may hold, by the
// section they are in ("" is the frontend block, whose set-var and acl
// lines are further checked by shadowFrontendOK). None of them can end a
// request, change its route, or write a table other than the shadow
// input: set-var, one track-sc2 into the shadow input, ACL declarations,
// the dedicated local6 log line, and the shadow's own peers section,
// tables, and log profile.
var shadowLine = map[string][]*regexp.Regexp{
	"": {
		regexp.MustCompile(`^log /dev/log len \d+ profile htad_shadow local6$`),
		regexp.MustCompile(`^http-request track-sc2 var\(txn\.hs_key\) table htad_shadow_in$`),
	},
	"peers htad_shadow": {
		regexp.MustCompile(`^bind [0-9.]+:10200 ssl crt [^ ]+ ca-file [^ ]+ verify required ssl-min-ver TLSv1\.3$`),
		regexp.MustCompile(`^default-server ssl crt [^ ]+ ca-file [^ ]+ verify required ssl-min-ver TLSv1\.3$`),
		regexp.MustCompile(`^server [a-z]+( [0-9.]+:10200)? verifyhost [a-z.]+$`),
	},
	"backend htad_shadow_in": {
		regexp.MustCompile(`^stick-table type ipv6 size [0-9k]+ expire 30s store http_req_cnt,http_req_rate\(10s\) peers htad_shadow$`),
	},
	"backend htad_shadow_agg": {
		regexp.MustCompile(`^stick-table type ipv6 size [0-9k]+ expire 30s store gpt\(4\) peers htad_shadow$`),
	},
	"backend htad_shadow_meta": {
		regexp.MustCompile(`^stick-table type ipv6 size 16 expire 2s store gpt\(4\) peers htad_shadow$`),
	},
	// Checked by shadowProfileOK: a format string is a sample-expression
	// surface of its own.
	"log-profile htad_shadow": nil,
}

var (
	shadowFormat = regexp.MustCompile(`^on any format "htad-shadow v=1 ([^"]+)"$`)
	shadowField  = regexp.MustCompile(`^[a-z_]+=(.+)$`)
	shadowTag    = regexp.MustCompile(`^(?:[a-z]+|%Ts|%ST|%tsc)$`)
	shadowLogVar = regexp.MustCompile(`^var\(txn\.hs_[a-z]+\)$`)
)

// shadowProfileOK reports whether line is an allowed log-profile
// directive: one format of key=value words whose values are a literal
// word, one of the %Ts, %ST, %tsc tags, or %[...] reading only shadow
// variables, since a sample expression in a log format runs per request
// and could write a table (sc_inc_gpc0) or run code (lua.*).
func shadowProfileOK(line string) bool {
	m := shadowFormat.FindStringSubmatch(line)
	if m == nil {
		return false
	}
	for _, w := range strings.Fields(m[1]) {
		f := shadowField.FindStringSubmatch(w)
		if f == nil {
			return false
		}
		v := f[1]
		if expr, ok := strings.CutPrefix(v, "%["); ok {
			expr, ok = strings.CutSuffix(expr, "]")
			if !ok {
				return false
			}
			for _, el := range sampleChain(expr) {
				if !shadowLogVar.MatchString(el) {
					return false
				}
			}
			continue
		}
		if !shadowTag.MatchString(v) {
			return false
		}
	}
	return true
}

// Frontend set-var and acl lines: the variable or ACL name, the sample
// expression, and the condition or matcher.
var (
	shadowSetVar = regexp.MustCompile(`^http-request set-var\(txn\.hs_[a-z]+\) (\S+)(?: (?:if|unless) (.+))?$`)
	shadowACL    = regexp.MustCompile(`^acl hs_[a-z0-9_]+ +(\S+) (.+)$`)
	shadowMatch  = regexp.MustCompile(`^(?:-m int )?(?:eq|le|ge) \d+$`)
	shadowCond   = regexp.MustCompile(`^(?:hs_[a-z0-9_]+|\|\|)$`)
)

// shadowSample lists the only fetches and converters a shadow sample
// expression may chain: they read the client address, the clock, the
// shadow's own counter (slot 2), the shadow tables, and shadow variables.
// Anything that writes (sc_inc_gpc0, src_inc_gpc0, ...) or runs code
// (lua.*) is absent.
var shadowSample = regexp.MustCompile(`^(?:src|ipmask\(32,64\)|sc_http_req_rate\(2\)|date\(0,ms\)|` +
	`and\(4294967295\)|ipv6\(::\)|sub\(txn\.hs_[a-z]+\)|var\(txn\.hs_[a-z]+\)|str\([a-z]+\)|` +
	`table_gpt\([0-3],htad_shadow_(?:meta|agg)\))$`)

// sampleChain splits a sample expression at its top-level commas.
func sampleChain(expr string) []string {
	var out []string
	depth, start := 0, 0
	for i, r := range expr {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, expr[start:i])
				start = i + 1
			}
		}
	}
	return append(out, expr[start:])
}

// shadowFrontendOK reports whether line is an allowed frontend shadow
// directive.
func shadowFrontendOK(line string) bool {
	if slices.ContainsFunc(shadowLine[""], func(re *regexp.Regexp) bool { return re.MatchString(line) }) {
		return true
	}
	var expr, rest string
	var restOK func(string) bool
	if m := shadowSetVar.FindStringSubmatch(line); m != nil {
		expr, rest = m[1], m[2]
		restOK = func(cond string) bool {
			for _, w := range strings.Fields(cond) {
				if !shadowCond.MatchString(w) {
					return false
				}
			}
			return true
		}
	} else if m := shadowACL.FindStringSubmatch(line); m != nil {
		expr, rest, restOK = m[1], m[2], shadowMatch.MatchString
	} else {
		return false
	}
	for _, el := range sampleChain(expr) {
		if !shadowSample.MatchString(el) {
			return false
		}
	}
	return restOK(rest)
}

// shadowNames are the identifiers only shadow blocks may use.
var shadowNames = []string{"htad_shadow", "txn.hs_", " hs_", "track-sc2", "local6"}

// TestStagingShadowExample checks the staging shadow example (phase 19)
// statically and, with HTA_HAPROXY set, with the stock configuration
// check:
//   - rollback: each shadow file is its "before" file plus marked blocks
//     and nothing else, byte for byte;
//   - the blocks hold only directives that cannot deny, route, or write
//     an existing table, and nothing outside them refers to the shadow;
//   - the shadow evaluates exactly the frozen authority rule that
//     examples/two-node enforces, with the existing limiter's threshold,
//     period, and key expression;
//   - slot 2 is free in the existing configuration
//     (scripts/shadow-slot-check.sh), and every existing peers-attached
//     table is declared before the shadow's (U1);
//   - htad.json names the shadow tables, sources, identities, and
//     addresses the HAProxy files use; no file holds PEM data or a
//     non-documentation address;
//   - each of the four files passes `haproxy -c -V` with zero-warning,
//     using disposable credentials for the shadow's names.
func TestStagingShadowExample(t *testing.T) {
	cfg, err := config.Load(filepath.Join(shadowDir, "htad.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalPeer != "htad" || len(cfg.Tables) != 1 || cfg.Tables[0].Name != "htad_shadow_in" ||
		cfg.Tables[0].Period != 10*time.Second || len(cfg.Outputs) != 2 ||
		cfg.Outputs[0].Name != "htad_shadow_agg" || cfg.Outputs[0].Input != "htad_shadow_in" ||
		cfg.Outputs[0].Kind != output.KindAggregate || cfg.Outputs[1].Name != "htad_shadow_meta" ||
		cfg.Outputs[1].Kind != output.KindMetadata || cfg.Outputs[1].Expire != output.MaxLease {
		t.Fatalf("htad.json: %+v", cfg)
	}
	if cfg.TLS == nil || cfg.InsecurePlaintextLoopbackLab {
		t.Fatalf("htad.json is not a mutual TLS configuration: %+v", cfg)
	}
	if d := cfg.Diagnostics; d == nil || d.AllowNonLoopback || !strings.HasPrefix(d.Listen, "127.0.0.1:") {
		t.Fatalf("htad.json diagnostics %+v, want a loopback listener", d)
	}
	checkShadowFiles(t)

	frozen := frozenDecisions(t)
	const aggIdentity = "htad.staging.example"
	ids := map[string]string{}
	for _, s := range cfg.Sources {
		ids[s.Name] = s.Identity
	}
	set, err := peertlstest.NewSet(t.TempDir(), aggIdentity, ids)
	if err != nil {
		t.Fatal(err)
	}
	haproxy := os.Getenv("HTA_HAPROXY")
	for _, node := range []string{"a", "b"} {
		src, ok := cfg.Source(node)
		if !ok {
			t.Fatalf("htad.json has no source %s", node)
		}
		before := readExample(t, "haproxy-"+node+".before.cfg")
		shadow := readExample(t, "haproxy-"+node+".shadow.cfg")
		base, blocks, err := splitShadow(shadow)
		if err != nil {
			t.Fatalf("%s.shadow: %v", node, err)
		}
		if base != before {
			t.Errorf("node %s: deleting the shadow blocks does not give haproxy-%s.before.cfg", node, node)
		}
		if len(blocks) != 2 {
			t.Fatalf("node %s: %d shadow blocks, want the frontend's and the sections'", node, len(blocks))
		}
		checkShadowBlocks(t, node, blocks)
		for _, name := range shadowNames {
			if strings.Contains(before, name) {
				t.Errorf("node %s: %q is used outside the shadow blocks", node, name)
			}
		}
		checkShadowRule(t, node, blocks[0], before, frozen)
		checkShadowOrder(t, node, shadow)
		listen, _, _ := strings.Cut(cfg.Listen, ":")
		for _, w := range []string{
			"    bind " + src.Address + " ssl crt /etc/haproxy/htad-shadow/peer.pem",
			"    server " + node + " verifyhost " + src.Identity + "\n" +
				"    server htad " + listen + ":10200 verifyhost " + aggIdentity + "\n",
			"\nfrontend fe_staging\n    bind " + strings.TrimSuffix(src.Address, ":10200") + ":80\n",
			"node=" + node + " ",
		} {
			if !strings.Contains(shadow, w) {
				t.Errorf("node %s: shadow lacks %q", node, w)
			}
		}
		for _, file := range []string{"haproxy-" + node + ".before.cfg", "haproxy-" + node + ".shadow.cfg"} {
			out, err := exec.CommandContext(t.Context(), filepath.Join("..", "..", "scripts", "shadow-slot-check.sh"),
				"2", filepath.Join(shadowDir, file)).CombinedOutput()
			if err != nil || !strings.Contains(string(out), "ok: slot 2 is free") {
				t.Errorf("shadow-slot-check.sh 2 %s: %v\n%s", file, err, out)
			}
		}
		if haproxy == "" {
			continue
		}
		for _, v := range []struct{ name, doc string }{{"before", before}, {"shadow", shadow}} {
			name, doc := v.name, v.doc
			checked := filepath.Join(t.TempDir(), "haproxy-"+node+"."+name+".cfg")
			zw := strings.Replace(doc, "\nglobal\n", "\nglobal\n    zero-warning\n", 1)
			zw = strings.NewReplacer("/etc/haproxy/htad-shadow/peer.pem", set.SourceCert(node),
				"/etc/haproxy/htad-shadow/trust.pem", set.SourceTrust(node)).Replace(zw)
			if werr := os.WriteFile(checked, []byte(zw), 0o600); werr != nil {
				t.Fatal(werr)
			}
			out, err := exec.CommandContext(t.Context(), haproxy, "-c", "-V", "-f", checked).CombinedOutput()
			if err != nil {
				t.Errorf("haproxy-%s.%s.cfg: haproxy -c -V: %v\n%s", node, name, err, out)
				continue
			}
			t.Logf("haproxy-%s.%s.cfg: haproxy -c -V (zero-warning): %s", node, name, strings.TrimSpace(string(out)))
		}
	}
	if haproxy == "" {
		t.Skip("HTA_HAPROXY not set: configuration check skipped")
	}
}

func readExample(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(shadowDir, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

var ipv4Literal = regexp.MustCompile(`\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`)

// documentation is where example addresses may come from: the TEST-NET
// blocks (RFC 5737) and loopback.
var documentation = []netip.Prefix{
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("127.0.0.0/8"),
}

// checkShadowFiles checks that the example directory holds exactly the
// expected files, none with PEM data or an address outside the
// documentation ranges.
func checkShadowFiles(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(shadowDir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, en := range entries {
		names = append(names, en.Name())
		doc := readExample(t, en.Name())
		if strings.Contains(doc, "-----BEGIN") {
			t.Errorf("%s embeds PEM data; examples hold file references only", en.Name())
		}
		for _, lit := range ipv4Literal.FindAllString(doc, -1) {
			a, perr := netip.ParseAddr(lit)
			if perr != nil || !slices.ContainsFunc(documentation, func(p netip.Prefix) bool { return p.Contains(a) }) {
				t.Errorf("%s: address %s is not a documentation or loopback address", en.Name(), lit)
			}
		}
	}
	// Exactly these files: the static checks above (no PEM, documentation
	// addresses only) must cover every file the example publishes, so a
	// new file, a README included, has to be added here deliberately.
	want := []string{"haproxy-a.before.cfg", "haproxy-a.shadow.cfg", "haproxy-b.before.cfg", "haproxy-b.shadow.cfg", "htad.json"}
	if !slices.Equal(names, want) {
		t.Errorf("example files %v, want %v", names, want)
	}
}

// checkShadowBlocks checks every directive of the blocks against
// shadowLine.
func checkShadowBlocks(t *testing.T, node string, blocks [][]string) {
	t.Helper()
	var tracks, logs, servers, htad int
	for i, block := range blocks {
		section := ""
		for _, raw := range block {
			line := strings.TrimSpace(raw)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			if i == 1 && raw == line {
				if _, ok := shadowLine[line]; !ok || line == "" {
					t.Errorf("node %s: shadow block opens section %q", node, line)
				}
				section = line
				continue
			}
			if i == 0 && raw == line {
				t.Errorf("node %s: frontend shadow block opens a section: %q", node, line)
				continue
			}
			ok := slices.ContainsFunc(shadowLine[section], func(re *regexp.Regexp) bool { return re.MatchString(line) })
			switch section {
			case "":
				ok = shadowFrontendOK(line)
				if strings.HasPrefix(line, "http-request track-sc") {
					tracks++
				}
				if strings.HasPrefix(line, "log ") {
					logs++
				}
			case "log-profile htad_shadow":
				ok = shadowProfileOK(line)
			case "peers htad_shadow":
				if strings.HasPrefix(line, "server ") {
					servers++
					if strings.HasPrefix(line, "server htad ") {
						htad++
					}
				}
			}
			if !ok {
				t.Errorf("node %s: %q in shadow section %q is not an allowed shadow directive", node, line, section)
			}
		}
	}
	// One tracking rule and one logger (a second would double every
	// record); the shadow peers section holds only this proxy and htad,
	// so the input is never replicated anywhere else.
	if tracks != 1 || logs != 1 {
		t.Errorf("node %s: %d track rules and %d log lines in the frontend shadow block, want 1 and 1", node, tracks, logs)
	}
	if servers != 2 || htad != 1 {
		t.Errorf("node %s: %d server lines (%d htad) in peers htad_shadow, want this proxy and htad", node, servers, htad)
	}
}

// frozenDecisions returns the decision lines of examples/two-node's
// node a: the authority variables, the ACLs, and the two deny rules.
func frozenDecisions(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(exampleDir, "haproxy-a.cfg"))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "acl ") || strings.HasPrefix(line, "http-request deny") ||
			strings.HasPrefix(line, "http-request set-var(txn.agg_") && !strings.HasPrefix(line, "http-request set-var(txn.agg_key)") {
			out = append(out, line)
		}
	}
	if len(out) != 12 {
		t.Fatalf("two-node example: %d decision lines, want 12:\n%s", len(out), strings.Join(out, "\n"))
	}
	return out
}

// checkShadowRule checks that the frontend block evaluates the frozen
// enforcement of examples/two-node (renamed) with the existing limiter's
// threshold, and records each enforced rule's decision where two-node
// denies.
func checkShadowRule(t *testing.T, node string, block []string, before string, frozen []string) {
	t.Helper()
	rename := strings.NewReplacer("htad_shadow_meta", "req_meta", "htad_shadow_agg", "req_agg",
		"txn.hs_", "txn.agg_", "hs_local_over", "local_over", "hs_over", "agg_over", "hs_", "agg_")
	var got []string
	for _, line := range block {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			got = append(got, rename.Replace(line))
		}
	}
	joined := "\n" + strings.Join(got, "\n") + "\n"
	for _, f := range frozen {
		want := f
		if strings.HasPrefix(f, "http-request set-var(txn.agg_lrate) ") {
			continue // the slot differs; checked below
		}
		if cond, ok := strings.CutPrefix(f, "http-request deny deny_status 429 "); ok {
			// Recorded instead of enforced.
			v := "txn.agg_agg"
			if cond == "if local_over" {
				v = "txn.agg_local"
			}
			want = "http-request set-var(" + v + ") str(deny) " + cond
		}
		if !strings.Contains(joined, "\n"+want+"\n") {
			t.Errorf("node %s: shadow lacks the frozen %q", node, want)
		}
	}
	for _, w := range []string{
		"http-request set-var(txn.agg_key) src,ipmask(32,64)",
		"http-request track-sc2 var(txn.agg_key) table htad_shadow_in",
		"http-request set-var(txn.agg_lrate) sc_http_req_rate(2)",
	} {
		if !strings.Contains(joined, "\n"+w+"\n") {
			t.Errorf("node %s: shadow lacks %q", node, w)
		}
	}
	for _, w := range []string{
		"    http-request set-var(txn.client_key) src,ipmask(32,64)\n",
		"    http-request deny deny_status 429 if { sc_http_req_rate(0) ge 100 }\n",
		"    stick-table type ipv6 size 200k expire 30s store http_req_rate(10s)\n",
	} {
		if !strings.Contains(before, w) {
			t.Errorf("node %s: the existing limiter no longer matches the shadow's key, period, or limit: lacks %q", node, w)
		}
	}
}

// checkShadowOrder checks the U1 declaration order: every table attached
// to an existing peers section is declared before any shadow table, and
// the frontend shadow block sits after the existing tracking and before
// the existing decisions.
func checkShadowOrder(t *testing.T, node, shadow string) {
	t.Helper()
	lastExisting, firstShadow := -1, -1
	for i, line := range strings.Split(shadow, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "stick-table ") || !strings.Contains(line, " peers ") {
			continue
		}
		if strings.HasSuffix(line, " peers htad_shadow") {
			if firstShadow < 0 {
				firstShadow = i
			}
		} else {
			lastExisting = i
		}
	}
	if firstShadow < 0 || lastExisting < 0 || lastExisting > firstShadow {
		t.Errorf("node %s: existing peers tables must be declared before the shadow's (last existing line %d, first shadow line %d)",
			node, lastExisting+1, firstShadow+1)
	}
	track := strings.Index(shadow, "track-sc1 var(txn.client_key)")
	block := strings.Index(shadow, "    "+shadowOpen)
	deny := strings.Index(shadow, "http-request deny deny_status 429 if { sc_http_req_rate(0)")
	if track >= block || block >= deny {
		t.Errorf("node %s: the frontend shadow block is not between the existing tracking and decisions", node)
	}
}

// TestShadowAllowlistRejects checks that the frontend and log-profile
// allowlists refuse lines that write another table, run code, or log on
// the existing facility, and accept the example's own forms.
func TestShadowAllowlistRejects(t *testing.T) {
	for _, line := range []string{
		`on any format "htad-shadow v=1 bump=%[sc_inc_gpc0(1)]"`,
		`on any format "htad-shadow v=1 x=%[lua.evil]"`,
		`on any format "htad-shadow v=1 x=%[var(txn.hs_key),lua.evil]"`,
		`on any format "htad-shadow v=1 ci=%ci"`,
		`on error format "htad-shadow v=1 node=a"`,
	} {
		if shadowProfileOK(line) {
			t.Errorf("log profile allowed %q", line)
		}
	}
	if line := `on any format "htad-shadow v=1 node=a ts=%Ts status=%ST term=%tsc auth=%[var(txn.hs_auth)] ` +
		`key=%[var(txn.hs_logkey)]"`; !shadowProfileOK(line) {
		t.Errorf("log profile refused %q", line)
	}
	for _, line := range []string{
		"http-request set-var(txn.hs_x) sc_inc_gpc0(1)",
		"acl hs_bump src_inc_gpc0(guard_state) -m found",
		"http-request set-var(txn.hs_x) var(txn.hs_key),lua.evil",
		"log /dev/log len 2048 profile htad_shadow local0",
		"http-request deny deny_status 429 if hs_over",
		"http-request set-var(txn.hs_x) str(x) if hs_bump { src_clr_gpc0(guard_state) }",
		"http-request set-var(txn.hs_x) sc_http_req_rate(1)",
		"acl hs_x var(txn.hs_key),table_gpt(1,guard_state) eq 1",
	} {
		if shadowFrontendOK(line) {
			t.Errorf("allowed %q", line)
		}
	}
	for _, line := range []string{
		"log /dev/log len 2048 profile htad_shadow local6",
		"http-request set-var(txn.hs_key) src,ipmask(32,64)",
		"http-request set-var(txn.hs_left) ipv6(::),table_gpt(1,htad_shadow_meta),sub(txn.hs_now),and(4294967295)",
		"acl hs_lease var(txn.hs_left) -m int le 2000",
		"http-request set-var(txn.hs_logkey) var(txn.hs_key) if hs_local_over || hs_meta hs_lease hs_v2 hs_gen hs_over",
	} {
		if !shadowFrontendOK(line) {
			t.Errorf("refused %q", line)
		}
	}
}
