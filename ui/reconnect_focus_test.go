package uiapp

import (
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestReconnectSecondConnectionKeepsFocus reproduces reconnecting the second
// connection in the sidebar: its row, buttons and expanded tree must stay
// mounted while reconnecting (so the clicked button is not unmounted and
// keyboard focus does not jump back to the first connection) and the active
// profile must stay on the second connection.
func TestReconnectSecondConnectionKeepsFocus(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders-a"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "payments-b"))
	defer clusterB.Close()

	a := kafka.NewProfile()
	a.ID = "focus-a"
	a.Name = "集群A"
	a.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	a.ClientID = "kafkaduo-focus-a"
	b := kafka.NewProfile()
	b.ID = "focus-b"
	b.Name = "集群B"
	b.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	b.ClientID = "kafkaduo-focus-b"

	st := newTestState(t, a, b)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("连接 " + a.Name); err != nil {
		t.Fatalf("connect A: %v", err)
	}
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(a.ID).Status == state.StatusConnected
	})
	if err := tt.Click("连接 " + b.Name); err != nil {
		t.Fatalf("connect B: %v", err)
	}
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(b.ID).Status == state.StatusConnected && len(st.Runtime(b.ID).Topics.Peek()) == 1
	})
	if st.ActiveProfileID.Peek() != b.ID {
		t.Fatalf("active after connect B = %q", st.ActiveProfileID.Peek())
	}

	// Simulate the reconnect window: while B is connecting, its buttons and
	// expanded tree must remain mounted instead of collapsing.
	states := st.ConnStates.Peek()
	next := map[string]state.ConnState{}
	for k, v := range states {
		next[k] = v
	}
	next[b.ID] = state.ConnState{Status: state.StatusConnecting, Message: "正在连接…"}
	st.ConnStates.Set(next)
	tt.Frame()
	if !tt.HasText("重新连接 " + b.Name) {
		t.Errorf("reconnect button unmounted while connecting; texts=%q", tt.Texts())
	}
	if !tt.HasText("payments-b") {
		t.Errorf("expanded tree collapsed while connecting; texts=%q", tt.Texts())
	}
	if st.ActiveProfileID.Peek() != b.ID {
		t.Errorf("active while connecting = %q, want %q", st.ActiveProfileID.Peek(), b.ID)
	}

	// Restore connected and drive the real reconnect through the sidebar.
	states = st.ConnStates.Peek()
	next = map[string]state.ConnState{}
	for k, v := range states {
		next[k] = v
	}
	next[b.ID] = state.ConnState{Status: state.StatusConnected, Message: "已连接", Brokers: 3, Topics: 1}
	st.ConnStates.Set(next)
	tt.Frame()
	if err := tt.Click("重新连接 " + b.Name); err != nil {
		t.Fatalf("reconnect B: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "B reconnected", func() bool {
		return st.ConnStateOf(b.ID).Status == state.StatusConnected
	})
	tt.Frame()
	if st.ActiveProfileID.Peek() != b.ID {
		t.Errorf("active after reconnecting B = %q, want %q", st.ActiveProfileID.Peek(), b.ID)
	}
	if !tt.HasText("payments-b") || !tt.HasText("重新连接 "+b.Name) {
		t.Errorf("B row/tree missing after reconnect; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
