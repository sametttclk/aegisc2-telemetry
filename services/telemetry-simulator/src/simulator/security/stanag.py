"""NATO STANAG 4774 confidentiality metadata & STANAG 4778 cryptographic binding."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any
from xml.etree import ElementTree as ET


class ClassificationLevel(StrEnum):
    UNCLASSIFIED = "UNCLASSIFIED"
    NATO_RESTRICTED = "NATO_RESTRICTED"
    NATO_CONFIDENTIAL = "NATO_CONFIDENTIAL"
    NATO_SECRET = "NATO_SECRET"


CLASSIFICATION_RANK: dict[ClassificationLevel, int] = {
    ClassificationLevel.UNCLASSIFIED: 0,
    ClassificationLevel.NATO_RESTRICTED: 1,
    ClassificationLevel.NATO_CONFIDENTIAL: 2,
    ClassificationLevel.NATO_SECRET: 3,
}


def canonical_json(obj: dict[str, Any]) -> bytes:
    """Deterministic UTF-8 canonical JSON representation for digest calculation."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class StanagEnvelopeSigner:
    """Builds and verifies STANAG 4774 / 4778 bound telemetry envelopes."""

    def __init__(self, key_id: str, hmac_secret: str, originator_id: str = "SENSOR-RADAR-AEGEAN-01") -> None:
        self.key_id = key_id
        self._secret_bytes = hmac_secret.encode("utf-8")
        self.originator_id = originator_id

    def build_label(
        self,
        classification: ClassificationLevel,
        releasable_to: list[str],
        created_at: datetime | None = None,
    ) -> dict[str, Any]:
        now = (created_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
        review = now + timedelta(days=3650)
        return {
            "standard": "STANAG-4774",
            "policyIdentifier": "NATO",
            "classification": classification.value,
            "categories": [
                {
                    "tagName": "RELEASABLE_TO",
                    "values": list(releasable_to),
                }
            ],
            "originatorId": self.originator_id,
            "creationDateTime": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "reviewDateTime": review.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }

    def sign_envelope(
        self,
        payload: dict[str, Any],
        classification: ClassificationLevel,
        releasable_to: list[str],
        created_at: datetime | None = None,
    ) -> dict[str, Any]:
        label = self.build_label(classification, releasable_to, created_at=created_at)
        data_digest = sha256_hex(canonical_json(payload))
        metadata_digest = sha256_hex(canonical_json(label))
        binding_input = f"{data_digest}:{metadata_digest}".encode("ascii")
        signature = hmac.new(self._secret_bytes, binding_input, hashlib.sha256).hexdigest()

        return {
            "schemaVersion": "1.0",
            "bindingInformation": {
                "standard": "STANAG-4778",
                "bindingAlgorithm": "HMAC-SHA256",
                "dataDigestAlgorithm": "SHA-256",
                "dataDigest": data_digest,
                "metadataDigest": metadata_digest,
                "signature": signature,
                "keyId": self.key_id,
            },
            "confidentialityLabel": label,
            "payload": payload,
        }

    def verify_envelope(self, envelope: dict[str, Any]) -> bool:
        """Verifies SHA-256 payload/metadata digests and HMAC-SHA256 STANAG 4778 binding."""
        try:
            binding = envelope["bindingInformation"]
            label = envelope["confidentialityLabel"]
            payload = envelope["payload"]
        except (KeyError, TypeError):
            return False

        expected_data_digest = sha256_hex(canonical_json(payload))
        expected_meta_digest = sha256_hex(canonical_json(label))

        if not hmac.compare_digest(expected_data_digest, str(binding.get("dataDigest", ""))):
            return False
        if not hmac.compare_digest(expected_meta_digest, str(binding.get("metadataDigest", ""))):
            return False

        binding_input = f"{expected_data_digest}:{expected_meta_digest}".encode("ascii")
        expected_sig = hmac.new(self._secret_bytes, binding_input, hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected_sig, str(binding.get("signature", "")))


def label_to_stanag4774_xml(label: dict[str, Any]) -> str:
    """Exports a confidentialityLabel dict to STANAG 4774 XML interoperability profile."""
    ns = "urn:nato:stanag:4774:confidentialitymetadatalabel:1:0"
    ET.register_namespace("s4774", ns)

    root = ET.Element(f"{{{ns}}}OriginatorConfidentialityLabel")
    conf_info = ET.SubElement(root, f"{{{ns}}}ConfidentialityInformation")
    ET.SubElement(conf_info, f"{{{ns}}}PolicyIdentifier").text = label["policyIdentifier"]
    ET.SubElement(conf_info, f"{{{ns}}}Classification").text = label["classification"]

    for cat in label.get("categories", []):
        cat_el = ET.SubElement(
            conf_info,
            f"{{{ns}}}Category",
            attrib={"TagName": cat["tagName"], "Type": "PERMISSIVE"},
        )
        for val in cat.get("values", []):
            ET.SubElement(cat_el, f"{{{ns}}}GenericValue").text = val

    ET.SubElement(root, f"{{{ns}}}CreationDateTime").text = label["creationDateTime"]
    if label.get("reviewDateTime"):
        ET.SubElement(root, f"{{{ns}}}ReviewDateTime").text = label["reviewDateTime"]

    return ET.tostring(root, encoding="unicode")
