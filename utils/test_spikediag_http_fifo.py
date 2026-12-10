import unittest
from unittest.mock import patch

import spikediag_http_fifo as decoder
import spikediag_analyze as analyzer


CLIENT, SERVER = b'\x0a\x00\x00\x01', b'\x0a\x00\x00\x02'


def packet(t, seq, response=False, length=None, head=None):
    if response:
        src, sport, dst, dport = SERVER, 2000, CLIENT, 1234
        length = 119 if length is None else length
        head = b'HTTP/1.1 200 OK\r\n' if head is None else head
    else:
        src, sport, dst, dport = CLIENT, 1234, SERVER, 2000
        length = 800 if length is None else length
        head = b'POST /ComposePost?username=x' if head is None else head
    return (t, src, sport, dst, dport, seq, 0, 0x18, 65535, length, head)


class PipelineTests(unittest.TestCase):
    def decode(self, entries):
        with patch.object(decoder, 'packets', return_value=iter(entries)):
            return decoder.analyse('fixture.pcap')

    def test_two_requests_before_either_response(self):
        pairs, meta = self.decode([packet(1., 100), packet(1.1, 900),
                                   packet(1.3, 200, True), packet(1.5, 319, True)])
        self.assertEqual(pairs, [(1., 1.3, 1.), (1.1, 1.5, 1.3)])
        self.assertEqual(meta['max_outstanding_per_connection'], 2)
        self.assertEqual(meta['pending'], 0)

    def test_main_analyzer_uses_fifo_for_pipelined_http(self):
        entries = [packet(1., 100), packet(1.1, 900),
                   packet(1.3, 200, True), packet(1.5, 319, True)]
        with patch.object(analyzer, 'packets', return_value=iter(entries)), \
                patch.object(decoder, 'packets', return_value=iter(entries)):
            result = analyzer.analyse_pcap('fixture.pcap')
        self.assertEqual(result['http'][(CLIENT, 1234, SERVER)], [(1., 1.3), (1.1, 1.5)])
        self.assertEqual(result['http_sequences'][(CLIENT, 1234, SERVER)], [100, 900])
        self.assertEqual(result['http_parser']['max_outstanding_per_connection'], 2)

    def test_cross_capture_matching_uses_sequence_when_prefix_is_missing(self):
        conn = (CLIENT, 1234, SERVER)
        client = {'http': {conn: [(1., 1.3), (1.01, 1.4)]}, 'http_sequences': {conn: [100, 900]}}
        server = {'http': {conn: [(1.011, 1.399)]}, 'http_sequences': {conn: [900]}}
        pairs = analyzer.match_http_captures(client, server)
        self.assertIsNone(pairs[0][3])
        self.assertEqual(pairs[1][3], (1.011, 1.399))

    def test_duplicate_request_does_not_shift_pairing(self):
        pairs, meta = self.decode([packet(1., 100), packet(1.2, 100), packet(1.3, 200, True)])
        self.assertEqual(pairs, [(1., 1.3, 1.)])
        self.assertEqual(meta['duplicate_data_segments'], 1)

    def test_request_continuation_is_not_another_request(self):
        pairs, meta = self.decode([packet(1., 100), packet(1.01, 900, length=100, head=b'continued-header'),
                                   packet(1.1, 200, True)])
        self.assertEqual(len(pairs), 1)
        self.assertEqual(meta['requests'], 1)

    def test_out_of_order_response_is_reassembled(self):
        entries = [packet(1., 100), packet(1.1, 900), packet(1.2, 200, True),
                   packet(1.3, 1700), packet(1.5, 438, True), packet(1.6, 319, True)]
        pairs, meta = self.decode(entries)
        self.assertEqual([p[1] for p in pairs], [1.2, 1.6, 1.6])
        self.assertEqual(meta['out_of_order_segments'], 1)

    def test_unsupported_response_fails_instead_of_silently_mispairing(self):
        with self.assertRaisesRegex(ValueError, 'unsupported HTTP response'):
            self.decode([packet(1., 100), packet(1.1, 200, True, length=238)])

    def test_unresolved_gap_fails(self):
        with self.assertRaisesRegex(ValueError, 'unresolved TCP gaps'):
            self.decode([packet(1., 100), packet(1.1, 1700)])


if __name__ == '__main__':
    unittest.main()
