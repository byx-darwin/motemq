"""The browser discovers only its local WS listeners using a separate console grant."""
import json

import test_broker


class Diagnostic(test_broker.BrokerFixture):
    request = test_broker.Broker.request
    login = test_broker.Broker.login
    api = '/api/admin/v1/DiagnosticService/GetContext'
    pb = '/pb/admin/v1/DiagnosticService/GetContext'

    def test_diagnostic_permission_and_per_login_workspace(self):
        self.env['MOTEMQ_ALLOW_RETAINED_WRITE'] = '1'
        admin = self.start_admin()
        self.request(self.api, 401, data='{}')
        cookie = self.login()
        self.request(self.api, 403, cookie, '{}')
        self.request(self.pb, 403, cookie, b'', True)
        self.stop(admin)
        self.env['MOTEMQ_ALLOW_DIAGNOSTIC'] = '1'
        self.start_admin()
        cookie = self.login()
        self.request(self.api, 403, cookie, '{}', extra={'Origin': 'https://other.invalid'})
        _, raw = self.request('/api/admin/v1/AuthService/GetSession', 200, cookie)
        self.assertIn('diagnostic:use', json.loads(raw)['data']['permissions'])
        headers, raw = self.request(self.api, 200, cookie, '{}')
        self.assertEqual(headers.getheader('Cache-Control'), 'no-store')
        session = json.loads(raw)['data']
        self.assertEqual(session['listeners'], [])
        marker = session['workspaceId']
        self.assertTrue(marker)
        for secret in (cookie.split(';')[0].split('=')[1], self.password,
                       self.env['MOTEMQ_ADMIN_PASSWORD'], self.env['MOTEMQ_STATUS_TOKEN']):
            self.assertNotIn(secret.encode(), raw)
        self.request(self.api, 401, 'motemq_session='+marker, '{}')
        self.stop(self.broker)
        self.request(self.api, 503, cookie, '{}')
        port = test_broker.ports()[0]
        self.env['MOTEMQ_WS_PORT'] = port
        self.broker = self.start('motemq-broker')
        self.wait_for(self.broker, self.address)
        _, raw = self.request(self.api, 200, cookie, '{}')
        data = json.loads(raw)['data']
        self.assertEqual(data['workspaceId'], marker)
        self.assertEqual(data['listeners'], [dict(transport='WS', port=int(port), path='/mqtt', mutualTls=False, address='127.0.0.1')])
        _, wire = self.request(self.pb, 200, cookie, b'', True)
        self.assertIn(marker.encode(), wire)
        self.assertIn(b'/mqtt', wire)
        self.request('/api/admin/v1/AuthService/Logout', 200, cookie, '{}')
        self.request(self.api, 401, cookie, '{}')
        _, raw = self.request(self.api, 200, self.login(), '{}')
        self.assertNotEqual(json.loads(raw)['data']['workspaceId'], marker)
