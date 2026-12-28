use strict;
use warnings;

use DBI;
use Test::More;

use vars qw($test_dsn $test_user $test_password);
use lib 't', '.';
require 'lib.pl';

# Bytes outside of the ASCII range are negative if char is signed. Passing
# these to isspace() or isdigit() is undefined behavior and resulted in a
# segfault on NetBSD 11.

my $dbh = DbiTestConnect($test_dsn, $test_user, $test_password,
                         { RaiseError => 1, PrintError => 0, AutoCommit => 1,
                           mysql_server_prepare => 0 });

my @values = (
    ["\xc3\xa9t\xc3\xa9",  'value that starts with a non-ASCII byte'],
    [" \xc3\xa9t\xc3\xa9", 'value with a non-ASCII byte after whitespace'],
    ["1\xc3\xa9",          'value with a non-ASCII byte after a digit'],
);

for my $guessing (0, 1) {
    $dbh->{mysql_bind_type_guessing} = $guessing;
    for my $test (@values) {
        my ($value, $name) = @$test;
        my ($hex) = $dbh->selectrow_array('SELECT HEX(?)', undef, $value);
        is($hex, uc(unpack('H*', $value)), "$name, bind type guessing: $guessing");
    }
}

# This isn't valid SQL, the server should return an error
ok(!eval { $dbh->do("\xc3\xa9 ?", undef, 1); 1 },
   'statement that starts with a non-ASCII byte fails');
is($dbh->err, 1064, 'syntax error from the server');

ok($dbh->disconnect());

done_testing();
