# Helper for t/05_spawn.t, with three roles given by the first argument:
#   worker [DIR]        serve tasks; on a clean exit, create a file in DIR
#   parent DIR          start 2 workers, give each a task, and die at once
#   grandchild PIDFILE  write the process id to PIDFILE and sleep
use v5.24;
use warnings;
use experimental qw(lexical_subs signatures);
use FindBin;
use lib "$FindBin::Bin/../../lib";
use File::Spec;
use Parallel::Pipes;
use POSIX ();
use Time::HiRes ();

my ($role, $file) = @ARGV;

if ($role eq 'grandchild') {
    open my $fh, '>', "$file.tmp" or die "$file.tmp: $!";
    print {$fh} $$;
    close $fh;
    rename "$file.tmp", $file or die "$file: $!";
    sleep 30;
} elsif ($role eq 'parent') {
    my $pipes = Parallel::Pipes->new(2, sub (@) {}, {
        spawn => [$^X, File::Spec->rel2abs($0), 'worker', $file],
    });
    $_->write(['sleep', 1]) for $pipes->pipes;
    POSIX::_exit(0);
} else {
    my $nested = eval { Parallel::Pipes->new(2, sub (@) {}, { spawn => [$^X, '-e', '1'] }); 'no error' } // $@;
    Parallel::Pipes->serve(sub ($task) {
        my ($what, $arg) = $task->@*;
        if ($what eq 'info') {
            return [$$, $ENV{PERL_PARALLEL_PIPES_WORKER} // 'unset', $nested];
        } elsif ($what eq 'sleep') {
            Time::HiRes::sleep($arg);
            return 'slept';
        } elsif ($what eq 'crash') {
            start_grandchild($arg);
            Time::HiRes::sleep(0.05) until -e $arg;
            POSIX::_exit(3);
        }
    });
    if ($file) {
        open my $fh, '>', "$file/clean-exit.$$" or die "$file/clean-exit.$$: $!";
    }
}

sub start_grandchild ($pidfile) {
    my @cmd = ($^X, File::Spec->rel2abs($0), 'grandchild', $pidfile);
    if ($^O eq 'MSWin32') {
        system { $cmd[0] } 1, @cmd;
    } elsif (!fork) {
        exec { $cmd[0] } @cmd or POSIX::_exit(255);
    }
}
