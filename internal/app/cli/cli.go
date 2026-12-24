package cli

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/bitmagnet-io/bitmagnet/internal/version"
	"github.com/urfave/cli/v2"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type Params struct {
	fx.In
	Args       []string `name:"cli_args"`
	Lifecycle  fx.Lifecycle
	Shutdowner fx.Shutdowner
	Commands   []*cli.Command `group:"commands"`
	Logger     *zap.SugaredLogger
}

type Result struct {
	fx.Out
	App *cli.App
}

func New(p Params) (Result, error) {
	commands := p.Commands
	sort.Slice(commands, func(i, j int) bool {
		return strings.Compare(commands[i].Name, commands[j].Name) < 0
	})

	name := "bitmagnet"

	if version.GitTag != "" {
		name += " " + version.GitTag
	}

	var notFound error

	app := &cli.App{
		Name:     name,
		Commands: commands,
		CommandNotFound: func(_ *cli.Context, command string) {
			notFound = fmt.Errorf("command not found: %s", command)
		},
		Version: version.GitTag,
	}

	app.Setup()

	run := func() error {
		// Not the context of OnStart, which ends as soon as the app has started.
		if err := app.RunContext(context.Background(), p.Args); err != nil {
			return err
		}

		return notFound
	}

	p.Lifecycle.Append(fx.Hook{
		OnStart: func(context.Context) error {
			// The program ends with its command, here and nowhere else: fx keeps the exit code of
			// whichever shutdown comes first. Some commands return at once, such as --help.
			//nolint:contextcheck
			go (func() {
				exitCode := 0

				if err := run(); err != nil {
					p.Logger.Errorw("cli command failed", "error", err)

					exitCode = 1
				}

				if err := p.Shutdowner.Shutdown(fx.ExitCode(exitCode)); err != nil {
					p.Logger.Errorw("cli shutdown failed", "error", err)
				}
			})()

			return nil
		},
	})

	return Result{
		App: app,
	}, nil
}
