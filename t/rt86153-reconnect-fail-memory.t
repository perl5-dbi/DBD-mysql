use strict;
use warnings;

use DBI;
use Test::More;
use vars qw($test_dsn $test_user $test_password);
use lib 't', '.';
require 'lib.pl';

my $COUNT_CONNECT = 4000;   # Number of connect/disconnect iterations

if (!$ENV{EXTENDED_TESTING}) {
    plan skip_all => "\$ENV{EXTENDED_TESTING} is not set\n";
}

unless (defined MemorySize()) {
    plan skip_all => "can't get the memory size, Proc::ProcessTable might not be installed or not support this platform\n";
}

plan tests => 1;

# run reconnect with a bad password
TestMemoryGrowth('failed connect', $COUNT_CONNECT, sub {
    eval { DBI->connect($test_dsn, $test_user, "$test_password ",
                        { RaiseError => 1,
                          PrintError => 1,
                          AutoCommit => 0 });};
});
