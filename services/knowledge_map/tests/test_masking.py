from __future__ import annotations

import unittest

from knowledge_map.masking import SecretMasker


class SecretMaskerTests(unittest.TestCase):
    def test_masks_credentials_pii_and_pem_keys(self):
        source = (
            "password: 'correct horse battery staple'\n"
            "Authorization: Bearer abcdefghijklmnopqrstuvwxyz123456\n"
            "Contact alice@example.org; MSISDN: +91 98765 43210\n"
            "-----BEGIN PRIVATE KEY-----\nprivate-key-material\n-----END PRIVATE KEY-----"
        )
        masked, counts = SecretMasker().mask(source)
        for secret in ("correct horse battery staple", "abcdefghijklmnopqrstuvwxyz123456",
                       "alice@example.org", "+91 98765 43210", "private-key-material"):
            self.assertNotIn(secret, masked)
        self.assertEqual(counts["credential"], 1)
        self.assertEqual(counts["authorization"], 1)
        self.assertEqual(counts["email"], 1)
        self.assertEqual(counts["subscriber_number"], 1)
        self.assertEqual(counts["private_key"], 1)

    def test_preserves_structured_telecom_identifiers_and_masks_high_entropy_tokens(self):
        token = "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"
        source = f"Cell ID 460-00-1234, host core01.example.net, token={token}"
        masked, counts = SecretMasker().mask(source)
        self.assertIn("460-00-1234", masked)
        self.assertIn("core01.example.net", masked)
        self.assertNotIn(token, masked)
        self.assertEqual(counts["high_entropy"], 1)


if __name__ == "__main__":
    unittest.main()
