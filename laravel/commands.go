package resilience

import (
	"context"
	"fmt"
	"strconv"

	laravel "go.laravel.com"
	"go.laravel.com/console"
)

var _ laravel.Command = (*statusCommand)(nil)

type statusCommand struct {
	pkg *Package
}

func (*statusCommand) Name() string { return "resilience:status" }

func (*statusCommand) Description() string {
	return "Display the live state of registered circuit breakers, bulkheads, and adaptive throttlers"
}

func (cmd *statusCommand) Run(_ context.Context, c *console.Console) error {
	if cmd.pkg == nil || (len(cmd.pkg.breakers) == 0 && len(cmd.pkg.bulkheads) == 0 && len(cmd.pkg.throttles) == 0) {
		c.Info("No resilience components registered.")
		return nil
	}

	if len(cmd.pkg.breakers) > 0 {
		rows := make([][]string, 0, len(cmd.pkg.breakers))
		for _, name := range sortedKeys(cmd.pkg.breakers) {
			cb := cmd.pkg.breakers[name]
			counts := cb.Counts()
			rows = append(rows, []string{
				name,
				cb.State().String(),
				strconv.FormatUint(uint64(counts.Requests), 10),
				strconv.FormatUint(uint64(counts.TotalFailures), 10),
				strconv.FormatUint(uint64(counts.ConsecutiveFailures), 10),
			})
		}
		c.Table([]string{"Breaker", "State", "Requests", "Failures", "Consecutive Failures"}, rows)
	}

	if len(cmd.pkg.bulkheads) > 0 {
		rows := make([][]string, 0, len(cmd.pkg.bulkheads))
		for _, name := range sortedKeys(cmd.pkg.bulkheads) {
			bh := cmd.pkg.bulkheads[name]
			rows = append(rows, []string{
				name,
				strconv.Itoa(bh.InFlight()),
				strconv.Itoa(bh.Capacity()),
			})
		}
		c.Table([]string{"Bulkhead", "In-Flight", "Capacity"}, rows)
	}

	if len(cmd.pkg.throttles) > 0 {
		rows := make([][]string, 0, len(cmd.pkg.throttles))
		for _, name := range sortedKeys(cmd.pkg.throttles) {
			th := cmd.pkg.throttles[name]
			rows = append(rows, []string{
				name,
				fmt.Sprintf("%.1f%%", th.DropProbability()*100),
			})
		}
		c.Table([]string{"Throttle", "Drop Probability"}, rows)
	}

	return nil
}
