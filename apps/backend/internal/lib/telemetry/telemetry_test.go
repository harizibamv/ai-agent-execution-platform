package telemetry

import (
	"os"
	"regexp"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A renamed metric would otherwise leave an alert that never fires.
func TestDashboardAndAlertsUseExistingMetrics(t *testing.T) {
	descriptions := make(chan *prometheus.Desc, 1000)
	NewMetrics().Registry.Describe(descriptions)
	close(descriptions)
	known := map[string]bool{"agentplatform_db_connections_in_use": true} // added by WatchPool
	name := regexp.MustCompile(`fqName: "([^"]+)"`)
	for d := range descriptions {
		known[name.FindStringSubmatch(d.String())[1]] = true
	}
	used := regexp.MustCompile(`agentplatform_[a-z_]+`)
	suffix := regexp.MustCompile(`_(bucket|count|sum)$`)
	for _, file := range []string{"alerts.yml", "grafana/dashboards/agentplatform.json"} {
		data, err := os.ReadFile("../../../../../deploy/monitoring/" + file)
		require.NoError(t, err)
		found := used.FindAllString(string(data), -1)
		require.NotEmpty(t, found, file)
		for _, m := range found {
			assert.True(t, known[m] || known[suffix.ReplaceAllString(m, "")], "%s uses %s, which does not exist", file, m)
		}
	}
}

// Prometheus cannot see the first event of a counter that did not exist before it, so the alerts would miss it.
func TestAlertedCountersExistBeforeTheFirstEvent(t *testing.T) {
	families, err := NewMetrics().Registry.Gather()
	require.NoError(t, err)
	states := map[string][]string{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "state" {
					states[f.GetName()] = append(states[f.GetName()], l.GetValue())
				}
			}
		}
	}
	assert.ElementsMatch(t, []string{"QUEUED", "FAILED"}, states["agentplatform_recoveries_total"])
	assert.ElementsMatch(t, []string{"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"}, states["agentplatform_runs_finished_total"])
}

// Prometheus sets these labels itself and renames ours, so an alert that uses them matches nothing.
func TestMetricsDoNotUseReservedLabels(t *testing.T) {
	descriptions := make(chan *prometheus.Desc, 1000)
	NewMetrics().Registry.Describe(descriptions)
	close(descriptions)
	reserved := regexp.MustCompile(`variableLabels: \{(?:[^}]*,)?(?:job|instance|mode)[,}]`)
	for d := range descriptions {
		assert.NotRegexp(t, reserved, d.String())
	}
}

func TestEveryAlertIsInTheRunbook(t *testing.T) {
	alerts, err := os.ReadFile("../../../../../deploy/monitoring/alerts.yml")
	require.NoError(t, err)
	runbook, err := os.ReadFile("../../../../../docs/RUNBOOK.md")
	require.NoError(t, err)
	names := regexp.MustCompile(`alert: (\w+)`).FindAllStringSubmatch(string(alerts), -1)
	require.NotEmpty(t, names)
	for _, name := range names {
		assert.Contains(t, string(runbook), "\n## "+name[1]+"\n")
	}
}
