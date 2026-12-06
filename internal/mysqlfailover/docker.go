package mysqlfailover

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type dockerEngine struct{ client *http.Client }

func localDocker() dockerEngine {
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	return dockerEngine{&http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", "/var/run/docker.sock")
		},
	}}}
}

type containerInfo struct {
	ID     string
	Config struct{ Labels map[string]string }
	State  struct {
		Running, Restarting, Paused bool
	}
	HostConfig struct{ RestartPolicy struct{ Name string } }
}

func (d dockerEngine) request(ctx context.Context, method, path string, data io.Reader, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://docker/containers/"+path, data)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 && (res.StatusCode != http.StatusNotModified || !strings.HasSuffix(path, "/stop?t=5")) {
		return fmt.Errorf("docker API %s %s: %s", method, path, res.Status)
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(out)
	}
	return nil
}

func (d dockerEngine) service(ctx context.Context, project, name string) (containerInfo, error) {
	filters, err := json.Marshal(map[string][]string{"label": {
		"com.docker.compose.project=" + project,
		"com.docker.compose.service=" + name,
		managedLabel + "=true",
	}})
	if err != nil {
		return containerInfo{}, err
	}
	var matches []struct {
		ID string `json:"Id"`
	}
	if err := d.request(ctx, http.MethodGet, "json?all=1&filters="+url.QueryEscape(string(filters)), nil, &matches); err != nil {
		return containerInfo{}, err
	}
	if len(matches) != 1 {
		return containerInfo{}, fmt.Errorf("expected one managed container for %s, found %d", name, len(matches))
	}
	return d.inspect(ctx, matches[0].ID)
}

func (d dockerEngine) inspect(ctx context.Context, name string) (containerInfo, error) {
	var info containerInfo
	err := d.request(ctx, http.MethodGet, name+"/json", nil, &info)
	return info, err
}

func (d dockerEngine) fence(ctx context.Context, id string) error {
	if err := d.request(ctx, http.MethodPost, id+"/update", strings.NewReader(`{"RestartPolicy":{"Name":"no"}}`), nil); err != nil {
		return err
	}
	if err := d.request(ctx, http.MethodPost, id+"/stop?t=5", nil, nil); err != nil {
		return err
	}
	info, err := d.inspect(ctx, id)
	if err != nil {
		return err
	}
	if info.State.Running || info.State.Restarting || info.State.Paused || info.HostConfig.RestartPolicy.Name != "no" {
		return fmt.Errorf("old primary is still active or may restart")
	}
	return nil
}
