package native

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
)

// ReplayProfile identifies the fixed adapter contract plus actual asset bytes.
// Increment the contract version if padding/Finish/decoding behavior changes.
// Assets must remain immutable while a configured model is running.
func ReplayProfile(cfg Config, segment, total int) (string, error) {
	cfg, err := validateConfig(cfg)
	if err != nil {
		return "", err
	}
	if segment <= 0 || total < segment || segment%2 != 0 || total%2 != 0 {
		return "", fmt.Errorf("invalid replay bounds")
	}
	sdk := ""
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, d := range info.Deps {
			if d.Path == "github.com/k2-fsa/sherpa-onnx-go-macos" {
				if d.Replace != nil {
					return "", fmt.Errorf("replaced SDK needs its own replay contract")
				}
				sdk = d.Path + "@" + d.Version + "#" + d.Sum
			}
		}
	}
	if sdk == "" {
		return "", fmt.Errorf("missing SDK build identity")
	}
	assets := map[string]string{}
	for _, name := range []string{encoderFile, decoderFile, joinerFile, tokensFile} {
		f, e := os.Open(filepath.Join(cfg.ModelDir, name))
		if e != nil {
			return "", e
		}
		h := sha256.New()
		_, e = io.Copy(h, f)
		ce := f.Close()
		if e != nil {
			return "", e
		}
		if ce != nil {
			return "", ce
		}
		assets[name] = fmt.Sprintf("%x", h.Sum(nil))
	}
	descriptor := struct {
		Contract, SDK, Platform string
		Threads, Segment, Total int
		Assets                  map[string]string
	}{"zipformer-replay-v1:16000:greedy:pad4800:tail9600:endpoint-off", sdk, runtime.GOOS + "/" + runtime.GOARCH, cfg.Threads, segment, total, assets}
	data, err := json.Marshal(descriptor)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}
