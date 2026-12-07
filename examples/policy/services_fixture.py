"""Test the service contracts used by the Java-only policy release."""

import json
from email.parser import BytesParser
from email.policy import default

from fixture_service import PREMIUM, FixtureHandler


DOCX = b"simulated rendered DOCX"
PDF = b"%PDF-1.4\nsimulated rendered PDF\n%%EOF\n"
FILE_STORAGE_KEY = "local-service-test"


class ServiceFixtureHandler(FixtureHandler):
    def do_GET(self):
        if self.path == "/api/drafts/draft%20%2F1":
            self.reply({"document": {
                "internalIds": {"id": "external-1"},
                "policy_id": "different-id-in-draft",
                "insuranceContract": {"totalPremiumAmount": PREMIUM},
                "parties": [
                    {
                        "draftPartyId": "draft-party-1", "role": ["POLICYHOLDER", "OWNER"],
                        "person": {"lastName": "Test", "firstName": "Holder"},
                    },
                    {
                        "draftPartyId": "draft-party-2", "role": ["DRIVER"],
                        "person": {"lastName": "Test", "firstName": "Driver",
                                   "driverLicense": {"docSeries": "AB", "docNumber": "123"}},
                    },
                ],
                "objects": [{
                    "draftObjectId": "draft-object-1", "type": "VEHICLE",
                    "document": {"vin": "TESTVIN", "writtenMake": "Demo", "writtenModel": "Car"},
                }],
            }})
        elif self.path.startswith("/api/projections/"):
            if self.path.endswith("/policy-1") and not getattr(self.server, "projection_requested", False):
                self.server.projection_requested = True
                self.reply({"error": "projection pending"}, status=404)
                return
            self.reply({"document": {"value": json.dumps({
                "OWNER": {"targetId": "person-1"},
                "POLICY_HOLDER": {"targetId": "person-1"},
                "DRIVER": [{"targetId": "person-2"}],
                "INSURED_OBJECT": {"targetId": "object-1"},
                "INSURANCE_CONTRACT": {
                    "contractSeries": "TEST", "contractNumber": "42", "totalPremiumAmount": PREMIUM,
                    "driverLimitIndicator": True, "utilisationPeriods": [
                        {"beginPeriod": "2026-01-01", "endPeriod": "2026-02-01"},
                    ],
                },
            })}})
        elif self.path == "/api/parties/person-1":
            self.reply({"profile": {"fullName": "Test Holder"}})
        elif self.path == "/api/parties/person-2":
            self.reply({"profile": {"fullName": "Test Driver", "driverLicense": {"series": "AB", "number": "123"}}})
        elif self.path == "/api/objects/object-1":
            self.reply({"document": {"vehicleDocument": {
                "vin": "TESTVIN", "writtenMake": "Demo", "writtenModel": "Car",
            }}})
        else:
            super().do_GET()

    def do_POST(self):
        content = self.rfile.read(int(self.headers["Content-Length"]))
        try:
            if self.headers.get_content_type() == "multipart/form-data":
                self.multipart(content)
            else:
                self.reply(self.json_result(json.loads(content)))
        except (AssertionError, KeyError, TypeError, ValueError) as error:
            self.reply({"error": str(error)}, status=422)

    def json_result(self, body):
        match self.path:
            case "/api/obligations":
                assert body == {"policyId": "policy-1", "amount": PREMIUM, "currency": "RUB"}
                return {"id": "obligation-1", "payload": body}
            case "/api/payment-links":
                assert body == {"obligationId": "obligation-1", "amount": PREMIUM, "currency": "RUB"}
                return {"id": "link-1", "payload": {**body, "url": "https://pay.example.invalid/link-1"}}
            case "/api/parties":
                assert body["partyType"] == "PERSON"
                name = body["attributes"]["fullName"]
                assert name["source"] == "DRAFT" and name["confidence"] == 1
                if name["value"] == "Test Holder ":
                    return {"partyId": "person-1"}
                assert name["value"] == "Test Driver "
                assert body["attributes"]["driverLicense"]["value"]["series"] == "AB"
                return {"partyId": "person-2"}
            case "/api/objects":
                assert body["objectType"] == "VEHICLE" and body["data"]["vehicleDocument"]["vin"] == "TESTVIN"
                return {"objectId": "object-1"}
            case "/api/policies/resolved":
                assert body["policyId"] == "policy-1"
                relations = body["__relations"]
                assert [entry["type"] for entry in relations] == [
                    "EXTERNAL_IDENTIFIERS", "INSURANCE_CONTRACT", "INSURED_OBJECT_TERMS",
                    "INSURED_OBJECT", "POLICY_HOLDER", "OWNER", "DRIVER",
                ]
                assert [entry["targetId"] for entry in relations[3:]] == [
                    "object-1", "person-1", "person-1", "person-2",
                ]
                return {"created": True}
            case _:
                raise ValueError(f"Unexpected JSON route {self.path}")

    def multipart(self, content):
        parts = BytesParser(policy=default).parsebytes(
            ("Content-Type: " + self.headers["Content-Type"] + "\r\n\r\n").encode() + content
        )
        fields = {part.get_param("name", header="Content-Disposition"): part for part in parts.iter_parts()}
        match self.path:
            case "/api/templates/process":
                assert fields["template"].get_filename() == "osago_policy.docx"
                assert fields["template"].get_payload(decode=True).startswith(b"PK")
                document = json.loads(fields["data"].get_payload(decode=True))
                assert document["policy"]["number"] == "42"
                assert document["policy_holder"]["full_name"] == "Test Holder"
                assert document["drivers"]["DRIVERS"][0]["license"] == "AB 123"
                assert document["inshurance_object"]["brand_model"] == "Demo Car"
                self.binary(DOCX, "application/vnd.openxmlformats-officedocument.wordprocessingml.document")
            case "/v1/convert/file":
                assert fields["file"].get_filename().endswith(".docx")
                assert fields["file"].get_payload(decode=True) == DOCX
                self.binary(PDF, "application/pdf")
            case "/api/v1/files":
                assert self.headers.get("X-API-Key") == FILE_STORAGE_KEY
                assert fields["bucketName"].get_payload(decode=True) == b"swagger-test-bucket"
                assert fields["entity_type"].get_payload(decode=True) == b"contract"
                assert fields["tags"].get_payload(decode=True) == b"legal"
                assert fields["file"].get_payload(decode=True) == PDF
                filename = fields["file"].get_filename()
                if filename == "bad-upload.pdf":
                    self.reply({"error": "fixture upload rejected"}, status=422)
                else:
                    self.reply({"uuid": filename, "checksum": "fixture-checksum"})
            case _:
                raise ValueError(f"Unexpected multipart route {self.path}")

    def binary(self, contents, content_type):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(contents)))
        self.end_headers()
        self.wfile.write(contents)
