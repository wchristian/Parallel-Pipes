# Helper for t/05_spawn.t: runs Parallel::Pipes::App in spawn mode and prints
# the results for the test to check. The spawned workers run this script
# again, and serve tasks in the App call instead of printing anything.
use v5.24;
use warnings;
use experimental qw(lexical_subs signatures);
use FindBin;
use lib "$FindBin::Bin/../../lib";
use File::Spec;
use Parallel::Pipes::App;
use Time::HiRes ();

my $method = shift;
my @spawn = ($^X, File::Spec->rel2abs($0), $method);

if ($method eq 'map') {
    my @result = Parallel::Pipes::App->map(
        num => 3,
        tasks => [1..20],
        spawn => \@spawn,
        work => sub ($num) {
            Time::HiRes::sleep(0.01);
            join ' ', $num * 2, $$, $ENV{PERL_PARALLEL_PIPES_WORKER} // 'unset';
        },
    );
    say "parent $$";
    say for @result;
} elsif ($method eq 'run') {
    my @task = (1..6);
    my ($done, $idle) = (0, 0);
    Parallel::Pipes::App->run(
        num => 3,
        tasks => \@task,
        spawn => \@spawn,
        work => sub ($num) { Time::HiRes::sleep(0.2); $num },
        after_work => sub ($num, @) { $done++; push @task, $num + 100 if $num < 4 },
        idle_tick => 0.05,
        idle_work => sub (@) { $idle++ },
    );
    say "done $done";
    say "idle ", $idle ? 'called' : 'not called';
}
