# -*- coding: utf-8 -*-
"""Unit tests for the snews_cs e-mail functions"""

import unittest
from unittest.mock import patch

from snews_cs import cs_email


class TestEmail(unittest.TestCase):
    @patch("snews_cs.cs_email.sender", "sender@example.com")
    @patch("snews_cs.cs_email.smtplib.SMTP")
    def test_send_email(self, mock_smtp):
        """An alert is put together and handed to the SMTP server"""
        cs_email.send_email({"alert_type": "TEST"})

        smtp = mock_smtp.return_value.__enter__.return_value
        self.assertTrue(smtp.sendmail.called)
        self.assertIn("SNEWS COINCIDENCE", smtp.sendmail.call_args.args[2])
