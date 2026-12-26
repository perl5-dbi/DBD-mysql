use strict;
use warnings;

use Test::More;
use DBD::mysql;

# https://github.com/perl5-dbi/DBD-mysql/issues/205
#
# The colon after the drive letter of a Windows path is not a separator.
# This only tests the parsing of the DSN and doesn't need a server.

my @tests = (
    # Windows paths
    ['test;mysql_ssl_ca_file=C:\certs\ca.pem',
        { database => 'test', mysql_ssl_ca_file => 'C:\certs\ca.pem' }],
    ['test;mysql_ssl_ca_file=C:/certs/ca.pem',
        { database => 'test', mysql_ssl_ca_file => 'C:/certs/ca.pem' }],
    ['mysql_ssl_ca_file=c:\my certs\ca.pem;database=test;port=3307',
        { database => 'test', port => 3307, mysql_ssl_ca_file => 'c:\my certs\ca.pem' }],
    ['database=test;mysql_ssl_client_key=C:\k.pem;mysql_ssl_client_cert=D:\c.pem;host=db1',
        { database => 'test', host => 'db1',
          mysql_ssl_client_key => 'C:\k.pem', mysql_ssl_client_cert => 'D:\c.pem' }],
    ['database=test;mysql_ssl_ca_file=C:\ca.pem:host=db1',
        { database => 'test', host => 'db1', mysql_ssl_ca_file => 'C:\ca.pem' }],

    # Other uses of a colon
    ['test',                { database => 'test' }],
    ['test:db1',            { database => 'test', host => 'db1' }],
    ['test:db1:3307',       { database => 'test', host => 'db1', port => 3307 }],
    ['database=c:d:3307',   { database => 'c', host => 'd', port => 3307 }],
    ['database=test;host=[::1];port=3307',
        { database => 'test', host => '::1', port => 3307 }],
    ['database=test;host=[2001:db8::1]:port=3307',
        { database => 'test', host => '2001:db8::1', port => 3307 }],
    ['database=test;mysql_ssl_ca_file=/etc/ssl/ca.pem;port=3307',
        { database => 'test', port => 3307, mysql_ssl_ca_file => '/etc/ssl/ca.pem' }],
);

plan tests => scalar(@tests);

for my $test (@tests) {
    my ($dsn, $expected) = @$test;
    my %got;
    DBD::mysql->_OdbcParse($dsn, \%got, ['database', 'host', 'port']);
    is_deeply(\%got, $expected, $dsn);
}
