use v5.24;
use warnings;
use experimental qw(lexical_subs signatures);
use File::Spec;
use File::Temp ();
use Parallel::Pipes;
use Test::More;
use Time::HiRes ();

my $pipes_pl = File::Spec->rel2abs('t/spawn/pipes.pl');
my $app_pl = File::Spec->rel2abs('t/spawn/app.pl');

sub run_app ($method) {
    open my $fh, '-|', $^X, $app_pl, $method or die "cannot run $app_pl: $!";
    chomp(my @line = <$fh>);
    close $fh;
    is $?, 0, "app.pl $method exits with 0";
    @line;
}

sub wait_for ($condition) {
    my $deadline = time + 20;
    Time::HiRes::sleep(0.1) until $condition->() or time > $deadline;
    $condition->();
}

subtest 'Parallel::Pipes::App->map' => sub (@) {
    my ($parent, @result) = run_app('map');
    my ($parent_pid) = $parent =~ /^parent (\d+)$/;
    my @double = map { (split / /)[0] } @result;
    my %pid = map { (split / /)[1] => 1 } @result;
    is_deeply \@double, [map { $_ * 2 } 1..20];
    is keys %pid, 3, 'tasks ran in 3 workers';
    ok !$pid{$parent_pid}, 'none of them is the parent';
    is_deeply [grep { (split / /)[2] ne 'unset' } @result], [], 'workers do not see the marker in %ENV';
};

subtest 'Parallel::Pipes::App->run' => sub (@) {
    is_deeply [run_app('run')], ['done 9', 'idle called'];
};

subtest 'workers' => sub (@) {
    my $pipes = Parallel::Pipes->new(2, sub (@) {}, { spawn => [$^X, $pipes_pl, 'worker'] });
    my @pipe = $pipes->pipes;
    $_->write(['info']) for @pipe;
    my @info = map { $pipes->is_ready($_); $_->read } @pipe;
    is_deeply [sort map { $_->[0] } @info], [sort map { $_->{pid} } @pipe], 'pids match';
    is $info[0][1], 'unset', 'marker is gone from %ENV';
    like $info[0][2], qr/cannot spawn workers of their own/, 'workers cannot spawn';
    $pipes->close;
};

subtest 'a crashed worker gives EOF, even while its child runs on' => sub (@) {
    my $tempdir = File::Temp::tempdir(CLEANUP => 1);
    my $pidfile = "$tempdir/grandchild";
    my $pipes = Parallel::Pipes->new(2, sub (@) {}, { spawn => [$^X, $pipes_pl, 'worker'] });
    my ($crasher, $healthy) = $pipes->pipes;
    $crasher->write(['crash', $pidfile]);
    $pipes->is_ready($crasher);
    my $result = $crasher->read;
    is $result, undef, 'EOF';
    open my $fh, '<', $pidfile or die "$pidfile: $!";
    my $grandchild = <$fh>;
    ok kill(0, $grandchild), 'grandchild still runs';
    kill KILL => $grandchild;
    $healthy->write(['sleep', 0]);
    $pipes->is_ready($healthy);
    is $healthy->read, 'slept', 'the other worker still works';
    $pipes->close;
};

subtest 'workers exit cleanly when the parent dies' => sub (@) {
    my $tempdir = File::Temp::tempdir(CLEANUP => 1);
    is system($^X, $pipes_pl, 'parent', $tempdir), 0;
    my @exit = wait_for(sub () { my @file = glob "$tempdir/clean-exit.*"; @file == 2 ? @file : () });
    is @exit, 2;
};

subtest '64 workers on Windows' => sub (@) {
    plan skip_all => 'only Windows limits the number of workers' if $^O ne 'MSWin32';
    my $pipes = Parallel::Pipes->new(64, sub (@) {}, { spawn => [$^X, $pipes_pl, 'worker'] });
    my @pipe = $pipes->pipes;
    $_->write(['info']) for @pipe;
    my %pid = map { $pipes->is_ready($_); ($_->read->[0] => 1) } @pipe;
    is keys %pid, 64;
    $pipes->close;
};

subtest 'errors' => sub (@) {
    my $new_error = sub ($number, $option) {
        eval { Parallel::Pipes->new($number, sub (@) {}, $option) };
        $@;
    };
    like $new_error->(2, { spawn => [$^X, '-e', 'exit 3'] }), qr/^Worker \d exited with status 768 before connecting/;
    like $new_error->(2, { spawn => "$^X $pipes_pl" }), qr/must be an array reference/;
    eval { Parallel::Pipes->serve(sub (@) {}) };
    like $@, qr/not started as a Parallel::Pipes worker/;
    if ($^O eq 'MSWin32') {
        like $new_error->(65, { spawn => [$^X, $pipes_pl] }), qr/at most 64/;
        like $new_error->(2, undef), qr/unless the 'spawn' option is given/;
    }
};

done_testing;
