package notification

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/transport"
	"io"
	"net"
	"net/http"
	"net/mail"
	"net/smtp"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Destination struct {
	Tenant, Scope, ID, Kind, Level    string
	URL, Secret                       string
	Address, From, To, User, Password string
}

func (d Destination) domain() string { return d.Tenant + "/" + d.Scope + "/" }
func (d Destination) valid() bool {
	if !model.ID.MatchString(d.ID) || !model.ID.MatchString(d.Tenant) || !model.ID.MatchString(d.Scope) || !slices.Contains([]string{"", "critical"}, d.Level) {
		return false
	}
	switch d.Kind {
	case "feishu", "dingtalk", "wecom", "pagerduty":
		u, err := url.Parse(d.URL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
			d.Address != "" || d.From != "" || d.To != "" || d.User != "" || d.Password != "" ||
			strings.ContainsAny(d.Secret, " \r\n\t") {
			return false
		}
		if d.Kind == "pagerduty" {
			return u.Path == "/v2/enqueue" && u.RawQuery == "" && d.Secret != ""
		}
		_, err = url.ParseQuery(u.RawQuery)
		return err == nil && (d.Kind != "wecom" || d.Secret == "")
	case "email":
		if d.URL != "" || d.Secret != "" {
			return false
		}
		host, port, err := net.SplitHostPort(d.Address)
		for _, addr := range []string{d.From, d.To} {
			v, e := mail.ParseAddress(addr)
			if e != nil || v.Address != addr || strings.ContainsAny(addr, "\r\n") {
				return false
			}
		}
		return host != "" && err == nil && port == "465" && (d.User == "") == (d.Password == "")
	}
	return false
}
func (r *Relay) Configure(list []Destination) error {
	routes := map[string]Destination{}
	counts := map[string]int{}
	for _, d := range list {
		k := d.domain() + d.ID
		counts[d.domain()]++
		if !d.valid() || counts[d.domain()] > 4 || routes[k].ID != "" {
			return errors.New("invalid notification configuration")
		}
		routes[k] = d
	}
	r.routes = routes
	return nil
}
func (r Relay) Queue(tx *store.Tx, domain, cluster string, alarm fleet.Alarm) error {
	if r.endpoint != "" {
		if err := Enqueue(tx, domain, cluster, alarm); err != nil {
			return err
		}
	}
	for k, d := range r.routes {
		if d.domain() != domain || d.Level != "" && alarm.Level != d.Level {
			continue
		}
		var v setting
		if err := tx.Read("channel/"+k, &v); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if v.Paused {
			continue
		}
		if err := enqueue(tx, domain, cluster, alarm, d.ID, k+"/"+alarm.ID); err != nil {
			return err
		}
	}
	return nil
}
func (e Event) message() string {
	return fmt.Sprintf("InferShift [%s] %s %s · %s%s · %d / %d · %s", e.Alarm.Level, e.Phase, e.Alarm.Kind, e.Domain, e.Cluster, e.Alarm.Value, e.Alarm.Limit, e.ID)
}

// PagerDuty correlates both phases of one alarm, even after a credential rotation.
func (e Event) incidentKey() string {
	return model.Hash([]string{e.Domain, e.Cluster, e.Channel, e.Alarm.ID})
}
func sign(key, body string) string {
	h := hmac.New(sha256.New, []byte(key))
	h.Write([]byte(body))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}
func (d Destination) webhook(ctx context.Context, e Event, now time.Time) (*http.Request, error) {
	u, err := url.Parse(d.URL)
	if err != nil {
		return nil, err
	}
	body := map[string]any{"msgtype": "text", "text": map[string]string{"content": e.message()}}
	if d.Kind == "pagerduty" {
		body = map[string]any{"routing_key": d.Secret, "dedup_key": e.incidentKey()}
		switch e.Phase {
		case "opened":
			body["event_action"] = "trigger"
			body["payload"] = map[string]string{
				"summary": e.message(), "severity": e.Alarm.Level,
				"source": e.Domain + e.Cluster, "class": e.Alarm.Kind,
			}
		case "resolved":
			body["event_action"] = "resolve"
		default:
			return nil, errors.New("invalid alert phase")
		}
	} else if d.Kind == "feishu" {
		body = map[string]any{"msg_type": "text", "content": map[string]string{"text": e.message()}}
		if d.Secret != "" {
			ts := strconv.FormatInt(now.Unix(), 10)
			body["timestamp"] = ts
			body["sign"] = sign(ts+"\n"+d.Secret, "")
		}
	} else if d.Kind == "dingtalk" && d.Secret != "" {
		ts := strconv.FormatInt(now.UnixMilli(), 10)
		q := u.Query()
		q.Set("timestamp", ts)
		q.Set("sign", sign(d.Secret, ts+"\n"+d.Secret))
		u.RawQuery = q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, "POST", u.String(), bytes.NewReader(model.Canonical(body)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Idempotency-Key", e.ID)
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}
func accepted(kind string, r io.Reader, e Event) bool {
	fields, err := transport.ProviderObject(r, 16384)
	if err != nil {
		return false
	}
	switch kind {
	case "pagerduty":
		var status, dedup string
		return json.Unmarshal(fields["status"], &status) == nil && status == "success" &&
			(fields["dedup_key"] == nil || json.Unmarshal(fields["dedup_key"], &dedup) == nil && dedup == e.incidentKey())
	case "feishu":
		return string(fields["code"]) == "0"
	case "wecom", "dingtalk":
		return string(fields["errcode"]) == "0"
	}
	return false
}
func (d Destination) mail(ctx context.Context, e Event, conf *tls.Config) error {
	cfg := conf.Clone()
	cfg.ServerName, _, _ = net.SplitHostPort(d.Address)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	dialer := tls.Dialer{Config: cfg}
	conn, err := dialer.DialContext(ctx, "tcp", d.Address)
	if err != nil {
		return errors.New("mail transport failed")
	}
	defer conn.Close()
	until, _ := ctx.Deadline()
	if err := conn.SetDeadline(until); err != nil {
		return err
	}
	c, err := smtp.NewClient(conn, cfg.ServerName)
	if err != nil {
		return errors.New("mail handshake failed")
	}
	defer c.Close()
	if d.User != "" && c.Auth(smtp.PlainAuth("", d.User, d.Password, cfg.ServerName)) != nil {
		return errors.New("mail authentication failed")
	}
	if c.Mail(d.From) != nil || c.Rcpt(d.To) != nil {
		return errors.New("mail recipient rejected")
	}
	w, err := c.Data()
	if err != nil {
		return errors.New("mail data refused")
	}
	_, err = fmt.Fprintf(w, "From: %s\r\nTo: %s\r\nSubject: InferShift %s %s\r\nMessage-ID: <%s@infershift.local>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n%s\r\n", d.From, d.To, e.Alarm.Kind, e.Phase, e.ID, base64.StdEncoding.EncodeToString([]byte(e.message())))
	if err != nil || w.Close() != nil {
		return errors.New("mail submission unconfirmed")
	}
	return nil
}
