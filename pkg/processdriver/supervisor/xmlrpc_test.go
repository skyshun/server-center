package supervisor

import (
	"errors"
	"strings"
	"testing"
)

func TestXMLRPCEncodeDecodeEdgeCases(t *testing.T) {
	req, err := encodeMethodCall("supervisor.startProcess", `a<b>c&"d"`, true, 42)
	if err != nil {
		t.Fatalf("encodeMethodCall failed: %v", err)
	}
	xmlStr := string(req)
	if !strings.Contains(xmlStr, "&lt;b&gt;") || !strings.Contains(xmlStr, "&amp;") || !strings.Contains(xmlStr, "<boolean>1</boolean>") || !strings.Contains(xmlStr, "<int>42</int>") {
		t.Fatalf("unexpected encoded XML: %s", xmlStr)
	}

	// Untyped <value>plain</value>, nested array/struct, double, i4, nil
	respXML := []byte(`<?xml version="1.0"?>
<methodResponse>
  <params>
    <param>
      <value>
        <struct>
          <member><name>plain</name><value>hello world</value></member>
          <member><name>num</name><value><i4>123</i4></value></member>
          <member><name>ratio</name><value><double>3.5</double></value></member>
          <member><name>ok</name><value><boolean>0</boolean></value></member>
          <member><name>empty</name><value><nil/></value></member>
          <member><name>list</name><value><array><data><value><string>x</string></value><value>y</value></data></array></value></member>
        </struct>
      </value>
    </param>
  </params>
</methodResponse>`)

	val, err := decodeMethodResponse(respXML)
	if err != nil {
		t.Fatalf("decodeMethodResponse failed: %v", err)
	}
	m, ok := val.(map[string]any)
	if !ok {
		t.Fatalf("expected map, got %T", val)
	}
	if m["plain"] != "hello world" || m["num"] != int64(123) || m["ratio"] != 3.5 || m["ok"] != false || m["empty"] != nil {
		t.Fatalf("unexpected decoded struct: %+v", m)
	}
	list := asStringSlice(m["list"])
	if len(list) != 2 || list[0] != "x" || list[1] != "y" {
		t.Fatalf("unexpected decoded list: %v", list)
	}

	// Fault decoding
	faultXML := []byte(`<?xml version="1.0"?><methodResponse><fault><value><struct>
		<member><name>faultCode</name><value><int>70</int></value></member>
		<member><name>faultString</name><value><string>NOT_RUNNING</string></value></member>
	</struct></value></fault></methodResponse>`)
	_, err = decodeMethodResponse(faultXML)
	var fe *FaultError
	if !errors.As(err, &fe) || fe.Code != FaultNotRunning || fe.Message != "NOT_RUNNING" {
		t.Fatalf("expected FaultError 70/NOT_RUNNING, got %v", err)
	}
}
