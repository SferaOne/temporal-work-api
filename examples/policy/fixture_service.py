"""Loopback stand-ins for policy, payment, files, and notification services."""

import json
from http.server import BaseHTTPRequestHandler


PREMIUM = 19.5
SIGNAL = {"id": "payment-success", "payload": {"obligationId": "obligation-1"}}
REJECTED_SIGNAL = {**SIGNAL, "id": "payment-rejected"}


class FixtureHandler(BaseHTTPRequestHandler):
    def reply(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/api/drafts/draft%20%2F1":
            self.reply({"document": {
                "insuranceContract": {"totalPremiumAmount": PREMIUM},
                "parties": [{"id": "customer-1"}],
                "objects": [{"id": "object-1"}],
            }})
        elif self.path == "/api/obligations/obligation-1":
            self.reply({"id": "obligation-1", "payload": {"policyId": "policy-1", "amount": PREMIUM}})
        elif self.path in ("/api/payments/payment-success", "/api/payments/payment-rejected"):
            self.reply({"payload": {
                "obligationId": "obligation-1",
                "obligation": {"policyId": "policy-1"},
                "externalPaymentId": "link-1",
                "amount": PREMIUM if self.path.endswith("-success") else PREMIUM + 1,
            }})
        elif self.path == "/probe?tag=one%20two&tag=three" and self.headers.get("X-Policy-Id") == "policy-1":
            self.reply({"file_size": 20_000_000})
        else:
            self.reply({"error": self.path}, status=404)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/api/obligations":
            if body != {"policyId": "policy-1", "amount": PREMIUM, "currency": "RUB"}:
                self.reply({"error": "unexpected obligation input"}, status=422)
                return
            result = {"id": "obligation-1", "payload": body}
        elif self.path == "/api/payment-links":
            if body != {"obligationId": "obligation-1", "amount": PREMIUM, "currency": "RUB"}:
                self.reply({"error": "unexpected payment link input"}, status=422)
                return
            result = {"id": "link-1", "payload": body}
        elif self.path == "/api/policies/resolved":
            if body != {"policyId": "policy-1", "__relations": ["profile-1", "storage-1"]}:
                self.reply({"error": "unexpected policy input"}, status=422)
                return
            result = {"created": True}
        elif self.path.startswith("/fixture/"):
            name = self.path.rsplit("/", 1)[-1]
            try:
                result = domain_activity(name, body)
            except (KeyError, ValueError) as error:
                self.reply({"error": str(error)}, status=422)
                return
        else:
            self.reply({"error": self.path}, status=404)
            return
        self.reply(result)

    def log_message(self, *_):
        pass


def domain_activity(name, body):
    if name == "Echo":
        return body
    data = body["data"]
    policy_id = body["policy_id"]
    if name == "SendToEmail":
        return {"message_id": f"email-{data['resolved_payment_link']['id']}"}
    if name == "SetStatus":
        return {"status": "timeout"}
    if name == "CheckPayment":
        if "status" in data:
            return {"result_status": data["status"]}
        obligation, payment, link = (data[key] for key in ("obligation", "payment", "resolved_payment_link"))
        paid = payment["payload"]
        matches = (
            obligation["id"] == paid["obligationId"] == link["payload"]["obligationId"]
            and obligation["payload"]["policyId"] == policy_id == paid["obligation"]["policyId"]
            and obligation["payload"]["amount"] == paid["amount"]
            and paid["externalPaymentId"] == link["id"]
        )
        return {"result_status": "received" if matches else "rejected"}
    if name == "ExtractPDNDataFromDraft":
        return {"parties": data["document"]["parties"]}
    if name == "ExtractInsuranceObjectDataFromDraft":
        return {"objects": data["document"]["objects"]}
    if name == "ExtractPolicyDataFromDraft":
        return {"policy_data": {"policyId": policy_id, "premium": data["document"]["insuranceContract"]}}
    if name == "SendPDNDataToCustomerProfile" and data["parties"] == [{"id": "customer-1"}]:
        return {"resolved_parties": ["profile-1"]}
    if name == "SendInsuranceObjectDataToInsurObjectStorage" and data["objects"] == [{"id": "object-1"}]:
        return {"resolved_insurance_objects": ["storage-1"]}
    if name == "ResolvePolicyReferences":
        return {"resolved_policy": {
            "policyId": data["policy_data"]["policyId"],
            "relations": data["resolved_parties"] + data["resolved_insurance_objects"],
        }}
    if name == "GetPolicyProjection":
        return {"projection": {"policyId": policy_id, "customerId": "profile-1", "objectId": "storage-1"}}
    if name == "GetPartyProjection":
        return {"resolved_parties": [data["projection"]["customerId"]]}
    if name == "GetInshuranceObjectProjection":
        return {"resolved_objects": [data["projection"]["objectId"]]}
    if name == "ResolvePolicy":
        return {"resolved_policy": {
            "policyId": data["projection"]["policyId"],
            "references": data["resolved_parties"] + data["resolved_objects"],
        }}
    if name == "PrintPolicy":
        return {"file_name": f"{data['resolved_policy']['policyId']}.docx", "file_size": 2048}
    if name == "ConvertToPdf":
        return {"converted_file_name": data["file_name"].replace(".docx", ".pdf"), "converted_file_size": 4096}
    if name == "UploadFileActivity":
        if policy_id == "bad-upload":
            raise ValueError("fixture upload rejected")
        return {"uuid": data["converted_file_name"], "checksum": "fixture-checksum"}
    if name == "SendEmailNotification":
        return {"message_id": f"email-{data['converted_file_name']}"}
    if name == "SendErrorEmailNotification" and policy_id == "bad-upload":
        return {"message_id": "email-print-error"}
    raise ValueError(f"Unknown operation or unexpected input: {name}")


if __name__ == "__main__":
    import argparse
    from http.server import ThreadingHTTPServer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8091)
    options = parser.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", options.port), FixtureHandler) as server:
        print(f"Policy fixtures on 127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()
