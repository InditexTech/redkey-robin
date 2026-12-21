// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package reconciler

import (
	"bytes"
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	redisv1 "github.com/inditextech/redkey-operator/api/v1beta1"
	"github.com/inditextech/redkey-robin/internal/config"
)

// An ERROR line means that someone has to act, and a stop of Robin is not that, wherever it lands: it was logged as
// `Failed to remove nodes during scale down: context canceled` in a soak when the pod was deleted during a scale-down
// (redkey-robin#208). The reconcile of a configuration logs the failures that end its cycle through logCycleError, which
// says the level of each error: a stop is INFO, a conflict is WARN and an error that is none of those stays an ERROR.
func TestReconcile_TheLevelOfAFailureThatEndsTheCycleSaysWhoHasToAct(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantLevel string
	}{
		{"Robin is stopped", context.Canceled, "INFO"},
		{"another writer updated the config", apierrors.NewConflict(
			schema.GroupResource{Group: "redkey.inditex.dev", Resource: "redkeyconfigs"}, "cfg", nil), "WARN"},
		{"an error that nothing expects", errors.New("the API server is on fire"), "ERROR"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pending := makeConfigWithLabels("cfg", 1, redisv1.ConfigPhasePending, 3, 0)
			fakeClient := fake.NewClientBuilder().WithScheme(testScheme).WithObjects(testRedkey(), pending).
				WithStatusSubresource(&redisv1.RedkeyConfig{}).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
						return tc.err
					},
				}).Build()
			r := NewReconciler(fakeClient, "test-cluster", "default",
				config.NewRuntimeConfigWithReconcilerIntervals(5*time.Second, 2*time.Second, 10*time.Second))
			var logs bytes.Buffer
			r.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

			if _, onError := r.reconcile(context.Background()); !onError {
				t.Fatal("the cycle that could not start the configuration must fail, to be retried")
			}

			line := ""
			for _, l := range strings.Split(logs.String(), "\n") {
				if strings.Contains(l, "Failed to set ConfigPhase to InProgress") {
					line = l
				}
			}
			if !strings.Contains(line, "level="+tc.wantLevel) {
				t.Errorf("the failure was logged as %q, want level %s", line, tc.wantLevel)
			}
		})
	}
}

// The failures that a cycle retries are logged through logCycleError, retryLater or logRetried, which know that a stop
// of Robin and a conflict are not errors, and not with logger.Error and the error, which makes every failure one: a new
// site has to be chosen on purpose. What stays an ERROR is a state that Robin does not know how to leave, and is listed.
func TestEveryErrorLogOfAnErrorIsOnPurpose(t *testing.T) {
	allowed := map[string]string{
		"Scale down cannot proceed without losing data": "a scale-down that would lose data needs a person, whatever stopped it",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) < 2 {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Error" || !isLogger(sel.X) {
				return true
			}
			msg, _ := call.Args[0].(*ast.BasicLit)
			if msg == nil || !logsAnError(call.Args[1:]) {
				return true
			}
			text, _ := strconv.Unquote(msg.Value)
			if _, ok := allowed[text]; !ok {
				t.Errorf("%s: %q is logged as an ERROR with its error: use logCycleError, retryLater or logRetried, "+
					"or list it in this test with the reason", fset.Position(call.Pos()), text)
			}
			return true
		})
	}
}

// isLogger reports whether expr is a logger: `logger` or `x.logger`.
func isLogger(expr ast.Expr) bool {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name == "logger"
	case *ast.SelectorExpr:
		return e.Sel.Name == "logger"
	}
	return false
}

// logsAnError reports whether the key and value arguments of a log call include the key "error".
func logsAnError(args []ast.Expr) bool {
	for _, a := range args {
		if lit, ok := a.(*ast.BasicLit); ok && lit.Value == `"error"` {
			return true
		}
	}
	return false
}
