// Package selftest holds deliberately broken tests that the
// qualification runner's self-test (TestRunnerSelfTest in package
// qualify) runs through the runner to prove that failures, skips,
// timeouts, bound violations, missing scenarios, and leftover processes
// and files all make a run fail. The tests skip unless EnvSelfTest is 1.
package selftest

// EnvSelfTest enables the deliberately broken tests.
const EnvSelfTest = "HTA_QUALIFY_SELFTEST"
