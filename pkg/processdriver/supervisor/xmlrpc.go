package supervisor

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultSocketPath is the standard Supervisor Unix Domain Socket path on Linux.
	DefaultSocketPath = "/var/run/supervisor.sock"
	// DefaultConfDir is the standard Supervisor managed config directory.
	DefaultConfDir = "/etc/supervisor/conf.d"
	// DefaultRPCEndpoint is the fixed HTTP URL routed through the Unix socket transport.
	DefaultRPCEndpoint = "http://unix/RPC2"

	maxXMLRPCResponseBytes = 16 * 1024 * 1024
)

// Supervisor XML-RPC fault codes defined by supervisord.
const (
	FaultUnknownMethod   = 1
	FaultIncorrectParams = 2
	FaultBadArguments    = 3
	FaultSignatureUnsup  = 4
	FaultShutdownState   = 6
	FaultBadName         = 10
	FaultBadSignal       = 11
	FaultNoFile          = 20
	FaultNotExecutable   = 21
	FaultFailed          = 30
	FaultAbnormalTerm    = 40
	FaultSpawnError      = 50
	FaultAlreadyStarted  = 60
	FaultNotRunning      = 70
	FaultSuccess         = 80
	FaultAlreadyAdded    = 90
	FaultStillRunning    = 91
	FaultCantReread      = 92
)

// FaultError represents an XML-RPC fault returned by supervisord.
type FaultError struct {
	Code    int
	Message string
}

func (e *FaultError) Error() string {
	return fmt.Sprintf("supervisor xmlrpc fault %d: %s", e.Code, e.Message)
}

// IsFault reports whether err is a FaultError with the given Supervisor fault code.
func IsFault(err error, code int) bool {
	var fe *FaultError
	return errors.As(err, &fe) && fe.Code == code
}

// xmlrpcClient is a lightweight pure-Go XML-RPC client communicating over a Unix Domain Socket.
type xmlrpcClient struct {
	endpoint   string
	httpClient *http.Client
	username   string
	password   string
}

func newUnixXMLRPCClient(socketPath string, timeout time.Duration, username, password string, customHTTP *http.Client) *xmlrpcClient {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := customHTTP
	if client == nil {
		transport := &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", socketPath)
			},
			DisableCompression: false,
			MaxIdleConns:       4,
			IdleConnTimeout:    30 * time.Second,
		}
		client = &http.Client{
			Transport: transport,
			Timeout:   timeout,
		}
	}
	return &xmlrpcClient{
		endpoint:   DefaultRPCEndpoint,
		httpClient: client,
		username:   username,
		password:   password,
	}
}

// Call executes an XML-RPC method and returns the decoded primary return value.
func (c *xmlrpcClient) Call(ctx context.Context, method string, params ...any) (any, error) {
	body, err := encodeMethodCall(method, params...)
	if err != nil {
		return nil, fmt.Errorf("encode xmlrpc %s: %w", method, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create xmlrpc request %s: %w", method, err)
	}
	req.Header.Set("Content-Type", "text/xml; charset=utf-8")
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("xmlrpc call %s: %w", method, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxXMLRPCResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("read xmlrpc response %s: %w", method, err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("xmlrpc %s: unexpected HTTP status %d: %s", method, resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	val, err := decodeMethodResponse(respBytes)
	if err != nil {
		return nil, err
	}
	return val, nil
}

func encodeMethodCall(method string, params ...any) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="utf-8"?>`)
	buf.WriteString("<methodCall><methodName>")
	if err := xml.EscapeText(&buf, []byte(method)); err != nil {
		return nil, err
	}
	buf.WriteString("</methodName>")
	if len(params) > 0 {
		buf.WriteString("<params>")
		for _, p := range params {
			buf.WriteString("<param>")
			if err := encodeValue(&buf, p); err != nil {
				return nil, err
			}
			buf.WriteString("</param>")
		}
		buf.WriteString("</params>")
	}
	buf.WriteString("</methodCall>")
	return buf.Bytes(), nil
}

func encodeValue(buf *bytes.Buffer, v any) error {
	buf.WriteString("<value>")
	switch val := v.(type) {
	case nil:
		buf.WriteString("<nil/>")
	case string:
		buf.WriteString("<string>")
		if err := xml.EscapeText(buf, []byte(val)); err != nil {
			return err
		}
		buf.WriteString("</string>")
	case bool:
		if val {
			buf.WriteString("<boolean>1</boolean>")
		} else {
			buf.WriteString("<boolean>0</boolean>")
		}
	case int:
		buf.WriteString("<int>")
		buf.WriteString(strconv.Itoa(val))
		buf.WriteString("</int>")
	case int32:
		buf.WriteString("<int>")
		buf.WriteString(strconv.FormatInt(int64(val), 10))
		buf.WriteString("</int>")
	case int64:
		buf.WriteString("<int>")
		buf.WriteString(strconv.FormatInt(val, 10))
		buf.WriteString("</int>")
	case float64:
		buf.WriteString("<double>")
		buf.WriteString(strconv.FormatFloat(val, 'f', -1, 64))
		buf.WriteString("</double>")
	case []string:
		buf.WriteString("<array><data>")
		for _, item := range val {
			if err := encodeValue(buf, item); err != nil {
				return err
			}
		}
		buf.WriteString("</data></array>")
	case []any:
		buf.WriteString("<array><data>")
		for _, item := range val {
			if err := encodeValue(buf, item); err != nil {
				return err
			}
		}
		buf.WriteString("</data></array>")
	case map[string]any:
		buf.WriteString("<struct>")
		for k, item := range val {
			buf.WriteString("<member><name>")
			if err := xml.EscapeText(buf, []byte(k)); err != nil {
				return err
			}
			buf.WriteString("</name>")
			if err := encodeValue(buf, item); err != nil {
				return err
			}
			buf.WriteString("</member>")
		}
		buf.WriteString("</struct>")
	default:
		return fmt.Errorf("unsupported xmlrpc param type %T", v)
	}
	buf.WriteString("</value>")
	return nil
}

func decodeMethodResponse(data []byte) (any, error) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("decode xmlrpc response: %w", err)
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		if se.Name.Local != "methodResponse" {
			return nil, fmt.Errorf("decode xmlrpc response: unexpected root element <%s>", se.Name.Local)
		}
		return parseMethodResponseBody(dec)
	}
}

func parseMethodResponseBody(dec *xml.Decoder) (any, error) {
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("parse methodResponse: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "params":
				return parseParams(dec)
			case "fault":
				return nil, parseFault(dec)
			default:
				if err := dec.Skip(); err != nil {
					return nil, err
				}
			}
		case xml.EndElement:
			if t.Name.Local == "methodResponse" {
				return nil, nil
			}
		}
	}
}

func parseParams(dec *xml.Decoder) (any, error) {
	var result any
	var gotParam bool
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "param" {
				val, err := parseParam(dec)
				if err != nil {
					return nil, err
				}
				if !gotParam {
					result = val
					gotParam = true
				}
			} else if err := dec.Skip(); err != nil {
				return nil, err
			}
		case xml.EndElement:
			if t.Name.Local == "params" {
				return result, nil
			}
		}
	}
}

func parseParam(dec *xml.Decoder) (any, error) {
	var val any
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "value" {
				v, err := parseValue(dec)
				if err != nil {
					return nil, err
				}
				val = v
			} else if err := dec.Skip(); err != nil {
				return nil, err
			}
		case xml.EndElement:
			if t.Name.Local == "param" {
				return val, nil
			}
		}
	}
}

func parseFault(dec *xml.Decoder) error {
	var faultVal any
	for {
		tok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("parse xmlrpc fault: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "value" {
				v, err := parseValue(dec)
				if err != nil {
					return fmt.Errorf("parse xmlrpc fault value: %w", err)
				}
				faultVal = v
			} else if err := dec.Skip(); err != nil {
				return err
			}
		case xml.EndElement:
			if t.Name.Local == "fault" {
				m, _ := faultVal.(map[string]any)
				code := int(asInt64(m["faultCode"]))
				msg := asString(m["faultString"])
				return &FaultError{Code: code, Message: msg}
			}
		}
	}
}

func parseValue(dec *xml.Decoder) (any, error) {
	var textBuf strings.Builder
	var hasChild bool
	var result any

	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.CharData:
			if !hasChild {
				textBuf.Write(t)
			}
		case xml.StartElement:
			hasChild = true
			switch t.Name.Local {
			case "string", "base64", "dateTime.iso8601":
				s, err := readSimpleText(dec, t.Name.Local)
				if err != nil {
					return nil, err
				}
				result = s
			case "int", "i4", "i8":
				s, err := readSimpleText(dec, t.Name.Local)
				if err != nil {
					return nil, err
				}
				n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
				if err != nil {
					return nil, fmt.Errorf("parse xmlrpc int %q: %w", s, err)
				}
				result = n
			case "boolean":
				s, err := readSimpleText(dec, t.Name.Local)
				if err != nil {
					return nil, err
				}
				trimmed := strings.TrimSpace(s)
				result = trimmed == "1" || strings.EqualFold(trimmed, "true")
			case "double":
				s, err := readSimpleText(dec, t.Name.Local)
				if err != nil {
					return nil, err
				}
				f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
				if err != nil {
					return nil, fmt.Errorf("parse xmlrpc double %q: %w", s, err)
				}
				result = f
			case "nil":
				if err := dec.Skip(); err != nil {
					return nil, err
				}
				result = nil
			case "struct":
				m, err := parseStruct(dec)
				if err != nil {
					return nil, err
				}
				result = m
			case "array":
				arr, err := parseArray(dec)
				if err != nil {
					return nil, err
				}
				result = arr
			default:
				if err := dec.Skip(); err != nil {
					return nil, err
				}
			}
		case xml.EndElement:
			if t.Name.Local == "value" {
				if hasChild {
					return result, nil
				}
				return textBuf.String(), nil
			}
		}
	}
}

func readSimpleText(dec *xml.Decoder, elemName string) (string, error) {
	var sb strings.Builder
	for {
		tok, err := dec.Token()
		if err != nil {
			return "", err
		}
		switch t := tok.(type) {
		case xml.CharData:
			sb.Write(t)
		case xml.StartElement:
			if err := dec.Skip(); err != nil {
				return "", err
			}
		case xml.EndElement:
			if t.Name.Local == elemName {
				return sb.String(), nil
			}
		}
	}
}

func parseStruct(dec *xml.Decoder) (map[string]any, error) {
	m := make(map[string]any)
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "member" {
				k, v, err := parseMember(dec)
				if err != nil {
					return nil, err
				}
				m[k] = v
			} else if err := dec.Skip(); err != nil {
				return nil, err
			}
		case xml.EndElement:
			if t.Name.Local == "struct" {
				return m, nil
			}
		}
	}
}

func parseMember(dec *xml.Decoder) (string, any, error) {
	var name string
	var val any
	for {
		tok, err := dec.Token()
		if err != nil {
			return "", nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "name":
				s, err := readSimpleText(dec, "name")
				if err != nil {
					return "", nil, err
				}
				name = s
			case "value":
				v, err := parseValue(dec)
				if err != nil {
					return "", nil, err
				}
				val = v
			default:
				if err := dec.Skip(); err != nil {
					return "", nil, err
				}
			}
		case xml.EndElement:
			if t.Name.Local == "member" {
				return name, val, nil
			}
		}
	}
}

func parseArray(dec *xml.Decoder) ([]any, error) {
	arr := make([]any, 0)
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "data" {
				items, err := parseArrayData(dec)
				if err != nil {
					return nil, err
				}
				arr = items
			} else if err := dec.Skip(); err != nil {
				return nil, err
			}
		case xml.EndElement:
			if t.Name.Local == "array" {
				return arr, nil
			}
		}
	}
}

func parseArrayData(dec *xml.Decoder) ([]any, error) {
	items := make([]any, 0)
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "value" {
				v, err := parseValue(dec)
				if err != nil {
					return nil, err
				}
				items = append(items, v)
			} else if err := dec.Skip(); err != nil {
				return nil, err
			}
		case xml.EndElement:
			if t.Name.Local == "data" {
				return items, nil
			}
		}
	}
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case float64:
		return int64(n)
	default:
		return 0
	}
}

func asStringSlice(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}
