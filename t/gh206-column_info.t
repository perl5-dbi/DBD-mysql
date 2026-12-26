use strict;
use warnings;

use DBI;
use Test::More;

use vars qw($test_dsn $test_user $test_password);
require "./t/lib.pl";

# https://github.com/perl5-dbi/DBD-mysql/issues/168
# https://github.com/perl5-dbi/DBD-mysql/issues/206
#
# column_info() should know about the JSON, spatial and vector types. It should
# not warn about them or report them as a different kind of type.

my $dbh = DbiTestConnect($test_dsn, $test_user, $test_password,
                         { RaiseError => 1, PrintError => 0, AutoCommit => 1 });

my $table = 'dbd_mysql_gh206';

sub check_type {
    my ($type, $column_size) = @_;

    $dbh->do("DROP TABLE IF EXISTS $table");
    $dbh->do("CREATE TABLE $table (id INT PRIMARY KEY, c $type)");

    my @warnings;
    local $SIG{__WARN__} = sub { push @warnings, @_ };
    my $info = $dbh->column_info(undef, undef, $table, 'c')->fetchrow_hashref();

    is_deeply(\@warnings, [], "$type: no warnings");
    is($info->{DATA_TYPE}, SQL_VARCHAR(), "$type: DATA_TYPE");
    is($info->{SQL_DATA_TYPE}, SQL_VARCHAR(), "$type: SQL_DATA_TYPE");
    is($info->{COLUMN_SIZE}, $column_size, "$type: COLUMN_SIZE");
    is($info->{NUM_PREC_RADIX}, undef, "$type: NUM_PREC_RADIX");
}

check_type('JSON', 4294967295);

SKIP: {
    skip "TiDB doesn't support spatial types", 1
        if $dbh->{mysql_serverinfo} =~ /TiDB/;

    check_type($_, 4294967295) for qw(
        GEOMETRY POINT LINESTRING POLYGON
        MULTIPOINT MULTILINESTRING MULTIPOLYGON GEOMETRYCOLLECTION
    );
}

SKIP: {
    # MySQL 9.0, MariaDB 11.7 and TiDB 8.4 or newer
    $dbh->do("DROP TABLE IF EXISTS $table");
    skip "Server doesn't support the VECTOR type", 1
        unless eval { $dbh->do("CREATE TABLE $table (c VECTOR(3))") };

    check_type('VECTOR(3)', 12);
}

$dbh->do("DROP TABLE IF EXISTS $table");
$dbh->disconnect();

done_testing();
