use strict;
use warnings;

use DBI;
use Test::More;
use vars qw($test_dsn $test_user $test_password);
use lib 't', '.';
require 'lib.pl';

my $COUNT_CONNECT = 4000;     # Number of connect/disconnect iterations
my $COUNT_PREPARE = 30000;    # Number of prepare/execute/finish iterations
my $COUNT_BIND    = 10000;    # Number of bind_param iterations

if (!$ENV{EXTENDED_TESTING}) {
        plan skip_all => "Skip \$ENV{EXTENDED_TESTING} is not set\n";
}

unless (defined MemorySize()) {
        plan skip_all => "can't get the memory size, Proc::ProcessTable might not be installed or not support this platform\n";
}

my ($dbh, $sth);
eval {$dbh= DBI->connect($test_dsn, $test_user, $test_password,
                                            { RaiseError => 1, PrintError => 1, AutoCommit => 0 });};
if ($@) {
        plan skip_all =>
                "no database connection";
}
$dbh->disconnect;
plan tests => 15 * 2;

for my $mysql_server_prepare (0, 1) {

note "Testing memory leaks with mysql_server_prepare=$mysql_server_prepare\n";

$dbh= DBI->connect($test_dsn, $test_user, $test_password,
                   { RaiseError => 1, PrintError => 1, AutoCommit => 0, mysql_server_prepare => $mysql_server_prepare, mysql_server_prepare_disable_fallback => 1 });

ok $dbh->do("DROP TABLE IF EXISTS dbd_mysql_t60leaks");

my $create= <<EOT;
CREATE TABLE dbd_mysql_t60leaks (
    id INT(4) NOT NULL DEFAULT 0,
    name VARCHAR(64) NOT NULL DEFAULT ''
    )
EOT

ok $dbh->do($create);

my $dbh2;
TestMemoryGrowth('connect/disconnect', $COUNT_CONNECT, sub {
    $dbh2 = DBI->connect($test_dsn, $test_user, $test_password,
                         { RaiseError => 1,
                           PrintError => 1,
                           AutoCommit => 0,
                           mysql_server_prepare => $mysql_server_prepare,
                         });
});
$dbh2->disconnect;

TestMemoryGrowth('prepare/execute/finish', $COUNT_PREPARE, sub {
    my $sth = $dbh->prepare("SELECT * FROM dbd_mysql_t60leaks");
    $sth->execute();
    $sth->finish();
});

{
    my $sth = $dbh->prepare("SELECT * FROM dbd_mysql_t60leaks");

    TestMemoryGrowth('execute/finish', $COUNT_PREPARE, sub {
        $sth->execute();
        $sth->finish();
    });
}

{
    my $sth = $dbh->prepare("SELECT * FROM dbd_mysql_t60leaks WHERE id = ? AND name = ?");

    TestMemoryGrowth('bind_param', $COUNT_BIND, sub {
        $sth->bind_param(1, 0);
        my $val = "x" x 1000000;
        $sth->bind_param(2, $val);
    });
}

$sth= $dbh->prepare("INSERT INTO dbd_mysql_t60leaks VALUES (?, ?)") ;

my $dataref= [[1, 'Jochen Wiedmann'],
    [2, 'Andreas König'],
    [3, 'Tim Bunce'],
    [4, 'Alligator Descartes'],
    [5, 'Jonathan Leffler']];

for (@$dataref) {
    ok $sth->execute($_->[0], $_->[1]),
        "insert into dbd_mysql_t60leaks values ($_->[0], '$_->[1]')";
}

TestMemoryGrowth('fetchrow_arrayref', $COUNT_PREPARE, sub {
    my $sth = $dbh->prepare("SELECT * FROM dbd_mysql_t60leaks");
    $sth->execute();
    my $row;
    while ($row = $sth->fetchrow_arrayref()) { }
    $sth->finish();
});

TestMemoryGrowth('fetchrow_hashref', $COUNT_PREPARE, sub {
    my $sth = $dbh->prepare("SELECT * FROM dbd_mysql_t60leaks");
    $sth->execute();
    my $row;
    while ($row = $sth->fetchrow_hashref()) { }
    $sth->finish();
});

ok $dbh->do("DROP TABLE dbd_mysql_t60leaks");
ok $dbh->disconnect;

}
