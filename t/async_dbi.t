use strict;
use warnings;

use Test::More;
use DBI;

BEGIN {
    if (!defined &DBI::is_wouldblock) {
        plan skip_all => 'DBI non-blocking core support (DBI::is_wouldblock) is not available';
    }
}

use vars qw($test_dsn $test_user $test_password);
require './t/lib.pl';

my $dbh;
eval {
    $dbh = DBI->connect(
        $test_dsn, $test_user, $test_password,
        { RaiseError => 0, PrintError => 0, AutoCommit => 1 }
    );
};
if (!$dbh) {
    plan skip_all => 'no database connection';
}

eval { $dbh->{Async} = 1; };
if ($@) {
    plan skip_all => 'DBD::mysql was not built with DBI non-blocking core support';
}

plan tests => 17;

cmp_ok($dbh->{Async}, '==', 1, 'Async attribute enabled on dbh');

my %watcher_events;
my $watcher = {
    on_add => sub {
        my ($fd, $mode) = @_;
        push @{ $watcher_events{add} }, { fd => $fd, mode => $mode };
    },
    on_remove => sub {
        my ($fd) = @_;
        push @{ $watcher_events{remove} }, { fd => $fd };
    },
};
$dbh->{AsyncWatcher} = $watcher;
$dbh->{RaiseError} = 1;
$dbh->{PrintError} = 0;

my $fd = $dbh->mysql_fd;
ok(defined $fd && $fd >= 0, 'Retrieved valid mysql_fd');

# 1. Statement-level async execution and _async_read_ready()
my $sth = $dbh->prepare('SELECT SLEEP(0.05), 42');
ok($sth, 'Prepared async statement handle');

my $rv;
eval { $rv = $sth->execute(); };
ok(!$@, 'Non-blocking execute() does not croak under RaiseError => 1');
is($rv, '0E0', 'execute() returns 0E0 on async yield');
ok(DBI::is_wouldblock($sth), 'DBI::is_wouldblock($sth) is true while query is in flight');
is($sth->err, undef, 'would-block does not overload sth->err');
cmp_ok($sth->{AsyncWantRead}, '==', 1, 'AsyncWantRead set on sth');
cmp_ok($dbh->{AsyncWantRead}, '==', 1, 'AsyncWantRead set on dbh');

ok($watcher_events{add} && @{ $watcher_events{add} } == 1, 'on_add watcher callback triggered');
is($watcher_events{add}->[0]->{fd}, $fd, 'on_add received mysql_fd');
is($watcher_events{add}->[0]->{mode}, 'r', 'on_add requested read mode');

my $ready_rv;
for (1 .. 50) {
    my $rin = '';
    vec($rin, $fd, 1) = 1;
    select($rin, undef, undef, 0.05);
    $ready_rv = $sth->_async_read_ready();
    last if !defined($ready_rv) || $ready_rv;
}

ok(defined($ready_rv) && $ready_rv, 'sth->_async_read_ready() finalized result');
cmp_ok($sth->{AsyncWantRead}, '==', 0, 'AsyncWantRead cleared on sth');
cmp_ok($dbh->{AsyncWantRead}, '==', 0, 'AsyncWantRead cleared on dbh');
ok($watcher_events{remove} && @{ $watcher_events{remove} } == 1, 'on_remove watcher callback triggered');

my $row = $sth->fetchrow_arrayref();
is($row->[1], 42, 'Fetched expected row value after _async_read_ready()');

$sth->finish();
$dbh->disconnect();
