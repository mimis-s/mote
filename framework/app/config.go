package app

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

// NewBuilderFromArgs 读取启动参数，不包含程序名和子命令。
// 命令行优先于 MOTE_MODE、MOTE_SERVICES 和 MOTE_CONFIG，未指定配置文件时不读盘。
func NewBuilderFromArgs(args []string) (*Builder, error) {
	flags := flag.NewFlagSet("mote", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	mode := flags.String("mode", os.Getenv("MOTE_MODE"), "运行模式")
	path := flags.String("config", os.Getenv("MOTE_CONFIG"), "YAML 配置文件路径")
	services := flags.String("services", os.Getenv("MOTE_SERVICES"), "逗号分隔的服务清单")
	if err := flags.Parse(args); err != nil {
		return nil, fmt.Errorf("app: %w", err)
	}
	if flags.NArg() != 0 {
		return nil, fmt.Errorf("app: unexpected argument %q", flags.Arg(0))
	}
	// 显式传入空值通常意味着部署变量缺失，不能意外回退到单点全量启动。
	var empty string
	flags.Visit(func(f *flag.Flag) {
		if strings.TrimSpace(f.Value.String()) == "" {
			empty = f.Name
		}
	})
	if empty != "" {
		return nil, fmt.Errorf("app: empty --%s", empty)
	}

	b := NewBuilder()
	if *mode != "" {
		b.WithMode(Mode(*mode))
	}
	if *services != "" {
		names := strings.Split(*services, ",")
		for i := range names {
			names[i] = strings.TrimSpace(names[i])
		}
		b.WithServices(names...)
	}
	if *path != "" {
		cfg, err := config.Load(*path)
		if err != nil {
			return nil, err
		}
		b.Add(di.SingleProvide(&configFile{path: *path, first: cfg}))
	}
	return b, nil
}

// 参数解析时提前检查配置文件。首次构建复用这次读取，后续构建各自加载新配置。
// Builder 在同一个协程内复用，每个节点独立管理订阅和轮询周期。
type configFile struct {
	path  string         // 后续构建节点时重新读取的 YAML 文件路径。
	first *config.Config // 解析参数时预加载的配置，首次构建取走后置空。
}

func (f *configFile) Constructor() (*config.Config, error) {
	if f.first != nil {
		cfg := f.first
		f.first = nil
		return cfg, nil
	}
	return config.Load(f.path)
}
