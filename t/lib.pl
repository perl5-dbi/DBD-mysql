use strict;
use warnings;

use Test::More;
use DBI::Const::GetInfoType;
use vars qw($mdriver $dbdriver $childPid $test_dsn $test_user $test_password);

$| = 1; # flush stdout asap to keep in sync with stderr

#
#   Driver names; EDIT THIS!
#
$mdriver = 'mysql';
$dbdriver = $mdriver; # $dbdriver is usually just the same as $mdriver.
                      # The exception is DBD::pNET where we have to
                      # to separate between local driver (pNET) and
                      # the remote driver ($dbdriver)


#
#   DSN being used; do not edit this, edit "$dbdriver.dbtest" instead
#


$::COL_NULLABLE = 1;
$::COL_KEY = 2;


my $file;
if (-f ($file = "t/$dbdriver.dbtest")  ||
    -f ($file = "$dbdriver.dbtest")    ||
    -f ($file = "../tests/$dbdriver.dbtest")  ||
    -f ($file = "tests/$dbdriver.dbtest")) {
    eval { require $file; };
    if ($@) {
	print STDERR "Cannot execute $file: $@.\n";
	print "1..0\n";
	exit 0;
    }
    $::test_dsn      = $::test_dsn || $ENV{'DBI_DSN'} || 'DBI:mysql:database=test';
    $::test_user     = $::test_user|| $ENV{'DBI_USER'}  ||  '';
    $::test_password = $::test_password || $ENV{'DBI_PASS'}  ||  '';
}
if (-f ($file = "t/$mdriver.mtest")  ||
    -f ($file = "$mdriver.mtest")    ||
    -f ($file = "../tests/$mdriver.mtest")  ||
    -f ($file = "tests/$mdriver.mtest")) {
    eval { require $file; };
    if ($@) {
	print STDERR "Cannot execute $file: $@.\n";
	print "1..0\n";
	exit 0;
    }
}

sub DbiTestConnect {
    return (eval { DBI->connect(@_) } or do {
        my $err;
        if ( $@ ) {
            $err = $@;
            $err =~ s/ at \S+ line \d+\s*$//;
        }
        if ( not $err ) {
            $err = $DBI::errstr;
            $err = "unknown error" unless $err;
            my $user = $_[1];
            my $dsn = $_[0];
            $dsn =~ s/^DBI:mysql://;
            $err = "DBI connect('$dsn','$user',...) failed: $err";
        }
        if ( $ENV{CONNECTION_TESTING} ) {
            BAIL_OUT "no database connection: $err";
        } else {
            plan skip_all => "no database connection: $err";
        }
    });
}

#
#   Print a DBI error message
#
# TODO - This is on the chopping block
sub DbiError ($$) {
    my ($rc, $err) = @_;
    $rc ||= 0;
    $err ||= '';
    $::numTests ||= 0;
    print "Test $::numTests: DBI error $rc, $err\n";
}

sub connection_id {
    my $dbh = shift;
    return 0 unless $dbh;

    # Paul DuBois says the following is more reliable than
    # $dbh->{'mysql_thread_id'};
    my @row = $dbh->selectrow_array("SELECT CONNECTION_ID()");

    return $row[0];
}

# nice function I saw in DBD::Pg test code
sub byte_string {
    my $ret = join( "|" ,unpack( "C*" ,$_[0] ) );
    return $ret;
}

sub SQL_VARCHAR { 12 };
sub SQL_INTEGER { 4 };

=head1 CheckRoutinePerms()

Check if the current user of the DBH has permissions to create/drop procedures

    if (!CheckRoutinePerms($dbh)) {
        plan skip_all =>
            "Your test user does not have ALTER_ROUTINE privileges.";
    }

=cut

sub CheckRoutinePerms {
    my $dbh = shift @_;

    # check for necessary privs
    local $dbh->{PrintError} = 0;
    eval { $dbh->do('DROP PROCEDURE IF EXISTS testproc') };
    return if $@ =~ qr/alter routine command denied to user/;

    return 1;
};

=head1 MinimumVersion()

Check to see if the database where the test run against is
of a certain minimum version

    if (!MinimumVersion($dbh, '5.0')) {
        plan skip_all =>
            "You must have MySQL version 5.0 and greater for this test to run";
    }

=cut

sub MinimumVersion {
    my $dbh = shift @_;
    my $version = shift @_;

    my ($major, $minor) = split (/\./, $version);

    if ( $dbh->get_info($GetInfoType{SQL_DBMS_VER}) =~ /(^\d+)\.(\d+)\./ ) {

        # major version higher than requested
        return 1 if $1 > $major;

        # major version too low
        return if $1 < $major;

        # check minor version
        return 1 if $2 >= $minor;
    }

    return;
}

=head1 ServerSupportsSSL()

Check whether the server accepts SSL/TLS connections.

Returns 1 if it does, 0 if it does not and undef if this can't be determined.

    my $ssl = ServerSupportsSSL($dbh);

The C<have_ssl> variable is used where available (MySQL before 8.4).
It was deprecated in MySQL 8.0.26 and removed in MySQL 8.4.0, so for newer
versions C<performance_schema.tls_channel_status> (MySQL 8.0.21+) is used.

=cut

sub ServerSupportsSSL {
    my $dbh = shift @_;

    local $dbh->{PrintError} = 0;
    local $dbh->{RaiseError} = 1;

    my $have_ssl = eval { $dbh->selectrow_hashref("SHOW VARIABLES WHERE Variable_name = 'have_ssl'") };
    if ($have_ssl and defined $have_ssl->{Value}) {
        return $have_ssl->{Value} eq 'YES' ? 1 : 0;
    }

    my $enabled = eval {
        $dbh->selectrow_array("SELECT VALUE FROM performance_schema.tls_channel_status WHERE CHANNEL = 'mysql_main' AND PROPERTY = 'Enabled'")
    };
    if (defined $enabled) {
        return lc($enabled) eq 'yes' ? 1 : 0;
    }

    return;
}

=head1 MemorySize()

Get the size of the virtual memory of the current process in bytes.

Returns undef if this can't be determined.

On Linux this only reads the size of the current process.
L<Proc::ProcessTable>, which is used on other platforms, creates objects for
all processes. That needs memory, which changes the size that is measured.

=cut

sub MemorySize {
    if ($^O eq 'linux' and open(my $fh, '<', '/proc/self/statm')) {
        my ($pages) = split ' ', scalar <$fh>;
        close $fh;
        require POSIX;
        return $pages * POSIX::sysconf(POSIX::_SC_PAGESIZE());
    }

    return unless eval { require Proc::ProcessTable };
    my $have_storable = eval { require Storable } ? 1 : 0;
    my $pt = Proc::ProcessTable->new('cache_ttys' => $have_storable);
    return unless grep { $_ eq 'size' } $pt->fields;
    for my $p (@{$pt->table}) {
        return $p->size if $p->pid == $$;
    }

    return;
}

=head1 TestMemoryGrowth()

Test that running code many times doesn't leak memory. This is one test.

    TestMemoryGrowth('connect/disconnect', 4000, sub { ... });

The size of a process can change without a leak, as memory allocators get
memory from the operating system in steps (128 KiB or more with glibc) and might
return some of it. So this doesn't look at the first 10% of the iterations and
allows for some growth, but not for more than 512 KiB in total. With 4000
iterations that detects leaks of about 150 bytes per iteration.

=cut

sub TestMemoryGrowth {
    my ($name, $count, $code) = @_;
    my $max_growth = 512 * 1024;
    my $warmup = int($count / 10);

    $code->() for 1 .. $warmup;
    MemorySize(); # The first call might need memory itself
    my $before = MemorySize();
    $code->() for $warmup + 1 .. $count;
    my $growth = MemorySize() - $before;

    local $Test::Builder::Level = $Test::Builder::Level + 1;
    return cmp_ok($growth, '<=', $max_growth, "No memory leak in $name (grew by $growth bytes)");
}

1;
