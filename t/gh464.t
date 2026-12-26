use strict;
use warnings;

use Config;

# https://github.com/perl5-dbi/DBD-mysql/issues/464
# Initializing the client library is not thread safe. When multiple threads
# made the first connection of a process at the same time this resulted in
# failures to connect, crashes and hangs.
#
# This doesn't need a server: the client library is initialized before trying
# to connect.

use constant THREADS   => 16;
use constant PROCESSES => 20;

BEGIN {
  if (!$Config{useithreads}) {
    print "1..0 # SKIP perl is not built with threads support\n";
    exit 0;
  }
}

use threads;
use threads::shared;
use DBI;

# The library is initialized only once per process, so every attempt to trigger
# the race needs a new process.
if (@ARGV && $ARGV[0] eq 'child') {
  # Without a handler this also ends the process if it hangs in the library.
  alarm(30);

  # Load the driver before creating the threads to have them connect at
  # the same time.
  DBI->install_driver('mysql');

  my $ready :shared = 0;
  my $go :shared = 0;

  my @threads = map {
    threads->create(sub {
      {
        lock($ready);
        $ready++;
        cond_signal($ready);
      }
      {
        lock($go);
        cond_wait($go) until $go;
      }
      my $dbh = eval {
        DBI->connect('DBI:mysql:database=test;host=localhost;mysql_socket=/nonexistent/gh464.sock',
          'gh464', '', { RaiseError => 0, PrintError => 0 });
      };
      return $@ ? "died: $@" : $dbh ? 'connected' : 'error ' . DBI->err;
    });
  } 1 .. THREADS;

  {
    lock($ready);
    cond_wait($ready) until $ready == THREADS;
  }
  {
    lock($go);
    $go = 1;
    cond_broadcast($go);
  }

  # CR_CONNECTION_ERROR or CR_CONN_HOST_ERROR
  #
  # Windows doesn't use the socket. So if there is a server on localhost then
  # that is used and ER_ACCESS_DENIED_ERROR is expected.
  my $expected = $^O eq 'MSWin32' ? qr/^error (?:200[23]|1045)$/ : qr/^error 200[23]$/;
  my @unexpected = grep { $_ !~ $expected } map { $_->join() } @threads;
  print STDERR "# unexpected result: $_\n" for @unexpected;
  exit(@unexpected ? 1 : 0);
}

require Test::More;
Test::More->import(tests => PROCESSES());

for my $i (1 .. PROCESSES) {
  my $status = system($^X, (map { "-I$_" } grep { !ref } @INC), $0, 'child');
  is($status, 0, "concurrent first connections from multiple threads ($i)");
}
