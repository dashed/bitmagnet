package httpserver

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/httpserver"
	"github.com/bitmagnet-io/bitmagnet/internal/importer"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type Params struct {
	fx.In
	Importer lazy.Lazy[importer.Importer]
	Logger   *zap.SugaredLogger
}

type Result struct {
	fx.Out
	Option httpserver.Option `group:"http_server_options"`
}

func New(p Params) Result {
	return Result{
		Option: &builder{
			importer: p.Importer,
			logger:   p.Logger.Named("importer"),
		},
	}
}

const ImportIDHeader = "X-Import-Id"

type builder struct {
	importer lazy.Lazy[importer.Importer]
	logger   *zap.SugaredLogger
}

func (builder) Key() string {
	return "import"
}

func (b builder) Apply(e *gin.Engine) error {
	i, err := b.importer.Get()
	if err != nil {
		return err
	}

	e.POST("/import", func(ctx *gin.Context) {
		b.handle(ctx, i)
	})

	return nil
}

func (b builder) handle(ctx *gin.Context, i importer.Importer) {
	importID := ctx.Request.Header.Get(ImportIDHeader)
	if importID == "" {
		importID = strconv.FormatUint(uint64(time.Now().Unix()), 10)
	}

	// The first counts go out while the client still sends lines. Unless the connection ends with the
	// answer, Go's server makes it ready for another request, and throws away lines not yet read.
	ctx.Header("Connection", "close")

	ai := i.New(ctx, importer.Info{
		ID: importID,
	})

	count, err := importItems(ctx, ai)

	// Close also after a bad line: the items before it still wait to be saved.
	if err = errors.Join(err, ai.Close()); err != nil {
		b.logger.Errorw("error importing", "error", err)
		ctx.Status(400)
		_, _ = ctx.Writer.WriteString(err.Error())

		return
	}

	ctx.Status(200)
	writeCount(ctx, count)

	_, _ = ctx.Writer.WriteString("import complete\n")
}

func writeCount(ctx *gin.Context, count int) {
	_, _ = fmt.Fprintf(ctx.Writer, "%d items imported\n", count)
}

// importItems sends the request's items to the import, up to the first bad one.
func importItems(ctx *gin.Context, ai importer.ActiveImport) (int, error) {
	s := bufio.NewScanner(ctx.Request.Body)
	s.Split(bufio.ScanRunes)

	var currentLine []rune

	count := 0
	addItem := func() error {
		item := importer.Item{}
		// todo: Fix this
		//nolint:musttag
		if err := json.Unmarshal([]byte(string(currentLine)), &item); err != nil {
			return err
		}

		if err := ai.Import(item); err != nil {
			return err
		}

		count++
		if count%1_000 == 0 {
			writeCount(ctx, count)

			if count%10_000 == 0 {
				ctx.Writer.Flush()
			}
		}

		return nil
	}

	for s.Scan() {
		for _, ch := range s.Text() {
			if ch == '\n' && len(currentLine) > 0 {
				if err := addItem(); err != nil {
					return count, err
				}

				currentLine = nil
			} else {
				currentLine = append(currentLine, ch)
			}
		}
	}

	if len(currentLine) > 0 {
		if err := addItem(); err != nil {
			return count, err
		}
	}

	// A request that was cut off is no complete import.
	return count, s.Err()
}
