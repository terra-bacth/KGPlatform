"""Conservative in-house credential/PII masking before any text reaches a model."""
from __future__ import annotations

import math
import re
from collections import Counter


class SecretMasker:
    """Mask explicit credentials and high-entropy tokens; preserve telecom topology IDs."""
    _patterns = [
        ("private_key", re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----.*?-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----", re.I | re.S)),
        ("authorization", re.compile(r"(?i)\b(?:authorization\s*:\s*)?Bearer\s+[A-Za-z0-9._~+/=-]{8,}")),
        ("credential", re.compile(r"(?i)\b(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|private[_-]?key)\b\s*(?:=|:|>)\s*(?:\"[^\"]*\"|'[^']*'|[^\s,;<>]+)")),
        ("email", re.compile(r"(?<![\w.+-])[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+")),
        ("subscriber_number", re.compile(r"(?i)\b(?:msisdn|subscriber[_ -]?number|mobile[_ -]?number|phone[_ -]?number)\b\s*(?:=|:|>)\s*\+?[0-9][0-9 ().-]{6,}[0-9]")),
        ("aws_key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ]
    _long_token = re.compile(r"(?<![A-Za-z0-9])[A-Za-z0-9+/=_-]{32,}(?![A-Za-z0-9])")
    _ipv4 = re.compile(r"^(?:\d{1,3}\.){3}\d{1,3}$")
    _fqdn = re.compile(r"(?i)^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$")

    @staticmethod
    def _entropy(value: str) -> float:
        length = len(value)
        counts = Counter(value)
        return -sum((count / length) * math.log2(count / length) for count in counts.values())

    def mask(self, text: str) -> tuple[str, dict[str, int]]:
        counts: Counter[str] = Counter()
        masked = text
        for kind, pattern in self._patterns:
            def replace(match: re.Match[str], category: str = kind) -> str:
                counts[category] += 1
                if category in {"credential", "subscriber_number"}:
                    value = match.group(0)
                    separator = re.search(r"\s*(?:=|:|>)\s*", value)
                    return value[:separator.end()] + "[REDACTED]" if separator else "[REDACTED]"
                return "[REDACTED_" + category.upper() + "]"
            masked = pattern.sub(replace, masked)

        def mask_long_token(match: re.Match[str]) -> str:
            token = match.group(0)
            if self._ipv4.fullmatch(token) or self._fqdn.fullmatch(token):
                return token
            # Telecom hostnames and equipment IDs are normally shorter and structured;
            # this high floor limits accidental redaction of ordinary identifiers.
            if len(token) >= 40 and self._entropy(token) >= 4.0:
                counts["high_entropy"] += 1
                return "[REDACTED_HIGH_ENTROPY]"
            return token

        masked = self._long_token.sub(mask_long_token, masked)
        return masked, dict(counts)
