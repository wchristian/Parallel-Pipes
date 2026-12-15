package Parallel::Pipes v1.0.0;
use v5.24;
use warnings;
use experimental qw(lexical_subs signatures);

our $TRIAL = 0;
use IO::Handle;
use IO::Select;

use constant WIN32 => $^O eq 'MSWin32';
use constant WORKER_ENV => 'PERL_PARALLEL_PIPES_WORKER';

# Take the worker marker out of %ENV as soon as the module loads, so that
# the programs a worker runs (builds, tests) don't see it.
my $WORKER = delete $ENV{+WORKER_ENV};

package Parallel::Pipes::Impl {
    use Storable ();
    sub new ($class, %option) {
        my $read_fh  = delete $option{read_fh}  or die;
        my $write_fh = delete $option{write_fh} or die;
        $write_fh->autoflush(1);
        bless { %option, read_fh => $read_fh, write_fh => $write_fh, buf => '' }, $class;
    }
    sub read ($self) {
        my $_size = $self->_read(4) or return;
        my $size = unpack 'I', $_size;
        my $freezed = $self->_read($size);
        Storable::thaw($freezed);
    }
    sub write ($self, $data) {
        my $freezed = Storable::freeze({data => $data});
        my $size = pack 'I', length($freezed);
        $self->_write("$size$freezed");
    }
    sub _read ($self, $size) {
        my $fh = $self->{read_fh};
        my $offset = length $self->{buf};
        while ($offset < $size) {
            my $len = sysread $fh, $self->{buf}, 65536, $offset;
            if (!defined $len) {
                # Treat a reset or aborted connection as EOF: a spawned worker
                # whose parent is gone gets one of these errors, where a pipe
                # would give EOF. Cygwin reports ECONNABORTED.
                last if $!{ECONNRESET} or $!{ECONNABORTED};
                die $!;
            } elsif ($len == 0) {
                last;
            } else {
                $offset += $len;
            }
        }
        return substr $self->{buf}, 0, $size, '';
    }
    sub _write ($self, $data) {
        my $fh = $self->{write_fh};
        my $size = length $data;
        my $offset = 0;
        while ($size) {
            my $len = syswrite $fh, $data, $size, $offset;
            if (!defined $len) {
                # Stop writing to a reset or aborted connection, as Windows
                # gives when the other side is gone; the next read then
                # gives EOF.
                last if $!{ECONNRESET} or $!{ECONNABORTED};
                die $!;
            } elsif ($len == 0) {
                last;
            } else {
                $size   -= $len;
                $offset += $len;
            }
        }
        $size;
    }
}
package Parallel::Pipes::Here {
    our @ISA = qw(Parallel::Pipes::Impl);
    use Carp ();
    sub new ($class, %option) {
        $class->SUPER::new(%option, _written => 0);
    }
    sub is_written ($self) {
        $self->{_written} == 1;
    }
    sub read ($self) {
        if (!$self->is_written) {
            Carp::croak("This pipe has not been written; you cannot read it");
        }
        $self->{_written}--;
        return unless my $read = $self->SUPER::read;
        $read->{data};
    }
    sub write ($self, $task) {
        if ($self->is_written) {
            Carp::croak("This pipe has already been written; you must read it first");
        }
        $self->{_written}++;
        $self->SUPER::write($task);
    }
}
package Parallel::Pipes::There {
    our @ISA = qw(Parallel::Pipes::Impl);
}
package Parallel::Pipes::Impl::NoFork {
    use Carp ();
    sub new ($class, %option) {
        bless {%option}, $class;
    }
    sub is_written ($self) {
        exists $self->{_result};
    }
    sub read ($self) {
        if (!$self->is_written) {
            Carp::croak("This pipe has not been written; you cannot read it");
        }
        delete $self->{_result};
    }
    sub write ($self, $task) {
        if ($self->is_written) {
            Carp::croak("This pipe has already been written; you must read it first");
        }
        my $result = $self->{work}->($task);
        $self->{_result} = $result;
    }
}

sub new ($class, $number, $work, $option = undef) {
    $option ||= {};
    my $spawn = $option->{spawn};
    if ($spawn and $number != 1) {
        die "The 'spawn' option must be an array reference.\n" if ref $spawn ne 'ARRAY';
        die "Spawned workers cannot spawn workers of their own; call serve() in them.\n" if $class->is_worker;
        die "Windows allows at most 64 spawned workers.\n" if WIN32 and $number > 64;
    } elsif (WIN32 and $number != 1) {
        die "The number of pipes must be 1 under WIN32 environment, unless the 'spawn' option is given.\n";
    }
    my $self = bless {
        work => $work,
        number => $number,
        no_fork => $number == 1,
        pipes => {},
        option => $option,
    }, $class;

    if ($self->no_fork) {
        $self->{pipes}{-1} = Parallel::Pipes::Impl::NoFork->new(pid => -1, work => $self->{work});
    } elsif ($spawn) {
        $self->_spawn($number);
    } else {
        $self->_fork for 1 .. $number;
    }
    $self;
}

sub is_worker ($class) { defined $WORKER }

sub serve ($class, $work) {
    die "This process was not started as a Parallel::Pipes worker.\n" if !defined $WORKER;
    my ($port, $token, $id) = split /:/, $WORKER;
    undef $WORKER;
    require IO::Socket::INET;
    my $sock = IO::Socket::INET->new(PeerAddr => '127.0.0.1', PeerPort => $port, Proto => 'tcp')
        or die "Worker $id cannot connect to 127.0.0.1:$port: $@\n";
    _no_inherit($sock);
    syswrite $sock, pack 'A32 N', $token, $id;
    my $there = Parallel::Pipes::There->new(read_fh => $sock, write_fh => $sock);
    while (my $read = $there->read) {
        $there->write( $work->($read->{data}) );
    }
    close $sock;
    return;
}

# Spawn mode: start each worker as a new process running $option->{spawn},
# and let it connect back to a socket listening on 127.0.0.1. Windows has no
# fork(2), and its select() only works on sockets.
sub _spawn ($self, $number) {
    require IO::Socket::INET;
    require POSIX;
    my $listen = IO::Socket::INET->new(
        Listen => $number, LocalAddr => '127.0.0.1', LocalPort => 0, Proto => 'tcp',
    ) or die "Cannot listen on 127.0.0.1: $@\n";
    _no_inherit($listen);
    my $token = _token();
    my %pending;
    my $ok = eval {
        for my $id (1 .. $number) {
            local $ENV{+WORKER_ENV} = join ':', $listen->sockport, $token, $id;
            $pending{$id} = _start_process($self->{option}{spawn}->@*);
        }
        $self->_accept_workers($listen, $token, \%pending);
        1;
    };
    if (!$ok) {
        my $error = $@;
        my @pid = ((values %pending), (map { $_->{pid} } $self->pipes));
        kill KILL => @pid;
        waitpid $_, 0 for @pid;
        $self->{pipes} = {};
        die $error;
    }
    $self->{spawned} = 1;
}

sub _token () {
    if (WIN32) {
        require Win32;
        # A random (version 4) GUID from CoCreateGuid, as 32 hex digits.
        (my $hex = Win32::GuidGen()) =~ tr/0-9A-F//cd;
        return $hex;
    }
    open my $fh, '<:raw', '/dev/urandom' or die "Cannot open /dev/urandom: $!\n";
    sysread $fh, my $bytes, 16;
    return unpack 'H32', $bytes;
}

sub _start_process (@cmd) {
    if (WIN32) {
        require Win32;
        # A parent without a console (wperl, GUI programs) makes Windows give
        # each console program it starts a console window of its own, so
        # start the workers with hidden windows. Workers that share the
        # parent's console are not affected.
        my $show = Win32::SetChildShowWindow(0);
        my $pid = system { $cmd[0] } 1, @cmd;
        Win32::SetChildShowWindow($show);
        die "Cannot start $cmd[0]: $!\n" if $pid <= 0;
        return $pid;
    }
    my $pid = fork // die "fork failed: $!\n";
    if ($pid == 0) {
        exec { $cmd[0] } @cmd or warn "Cannot exec $cmd[0]: $!\n";
        POSIX::_exit(255);
    }
    return $pid;
}

sub _accept_workers ($self, $listen, $token, $pending) {
    my $deadline = time + 60;
    my $select = IO::Select->new($listen);
    while ($pending->%*) {
        die "Workers @{[sort keys $pending->%*]} did not connect within 60 seconds.\n" if time > $deadline;
        if (!$select->can_read(0.5)) {
            for my $id (keys $pending->%*) {
                next if waitpid($pending->{$id}, POSIX::WNOHANG()) <= 0;
                die "Worker $id exited with status $? before connecting.\n";
            }
            next;
        }
        my $sock = $listen->accept or next;
        my $id = _handshake($sock, $token);
        my $pid = defined $id ? delete $pending->{$id} : undef;
        if (!$pid) {
            close $sock;
            next;
        }
        _no_inherit($sock);
        $self->{pipes}{$pid} = Parallel::Pipes::Here->new(pid => $pid, read_fh => $sock, write_fh => $sock);
    }
}

# Read the worker's greeting, the shared token and its id, before anything
# is thawed from the connection, so that Storable::thaw only sees data from
# our own workers, not from any local process that connects to the port.
sub _handshake ($sock, $token) {
    my $select = IO::Select->new($sock);
    my $buf = '';
    while (length $buf < 36) {
        return if !$select->can_read(5);
        my $len = sysread $sock, $buf, 36 - length $buf, length $buf;
        return if !$len;
    }
    my ($got, $id) = unpack 'A32 N', $buf;
    return $got eq $token ? $id : undef;
}

# Make sockets non-inheritable on Windows, because perl starts every child
# process with handle inheritance on, so a worker's build commands would
# hold copies of its socket, and the parent would not see EOF when the
# worker dies. On Unix, perl already sets close-on-exec on them.
sub _no_inherit ($fh) {
    return if !WIN32;
    require Win32API::File;
    Win32API::File::SetHandleInformation(
        Win32API::File::FdGetOsFHandle(fileno $fh), Win32API::File::HANDLE_FLAG_INHERIT(), 0,
    ) or die "Cannot make a socket non-inheritable: $^E\n";
}

sub no_fork ($self) { $self->{no_fork} }

sub _fork ($self) {
    my $work = $self->{work};
    pipe my $read_fh1, my $write_fh1;
    pipe my $read_fh2, my $write_fh2;
    my $pid = fork;
    die "fork failed" unless defined $pid;
    if ($pid == 0) {
        srand;
        close $_ for $read_fh1, $write_fh2, map { ($_->{read_fh}, $_->{write_fh}) } $self->pipes;
        my $there = Parallel::Pipes::There->new(read_fh  => $read_fh2, write_fh => $write_fh1);
        while (my $read = $there->read) {
            $there->write( $work->($read->{data}) );
        }
        exit;
    }
    close $_ for $write_fh1, $read_fh2;
    $self->{pipes}{$pid} = Parallel::Pipes::Here->new(
        pid => $pid, read_fh => $read_fh1, write_fh => $write_fh2,
    );
}

sub pipes ($self) {
    map { $self->{pipes}{$_} } sort { $a <=> $b } keys $self->{pipes}->%*;
}

sub is_ready ($self, @args) {
    return $self->pipes if $self->no_fork;

    my @pipes = @args ? @args : $self->pipes;
    if (my @ready = grep { $_->{_written} == 0 } @pipes) {
        return @ready;
    }

    my $select = IO::Select->new(map { $_->{read_fh} } @pipes);
    my @ready;
    if (my $tick = $self->{option}{idle_tick}) {
        while (1) {
            if (my @r = $select->can_read($tick)) {
                @ready = @r;
                last;
            }
            $self->{option}{idle_work}->();
        }
    } else {
        @ready = $select->can_read;
    }

    my @return;
    for my $pipe (@pipes) {
        if (grep { $pipe->{read_fh} == $_ } @ready) {
            push @return, $pipe;
        }
    }
    return @return;
}

sub is_written ($self) {
    grep { $_->is_written } $self->pipes;
}

sub close ($self) {
    return if $self->no_fork;

    # Shut the sockets of spawned workers down explicitly, so that they see
    # EOF even where another process holds an inherited copy of a socket.
    if ($self->{spawned}) {
        shutdown $_->{write_fh}, 2 for $self->pipes;
    }
    close $_ for map { ($_->{write_fh}, $_->{read_fh}) } $self->pipes;
    # Reap spawned workers by pid, because on Windows, perl's wait() fails
    # with 64 children (MsgWaitForMultipleObjects takes at most 63 handles).
    if ($self->{spawned}) {
        waitpid $_, 0 for keys $self->{pipes}->%*;
        $self->{pipes} = {};
    }
    while ($self->{pipes}->%*) {
        my $pid = wait;
        if (delete $self->{pipes}{$pid}) {
            # OK
        } else {
            warn "wait() unexpectedly returns $pid\n";
        }
    }
}

1;
__END__

=encoding utf-8

=head1 NAME

Parallel::Pipes - parallel processing using pipe(2) for communication and synchronization

=head1 SYNOPSIS

  use Parallel::Pipes;

  my $pipes = Parallel::Pipes->new(5, sub ($task) {
    # this is a worker code
    my $result = do_work($task);
    return $result;
  });

  my $queue = Your::TaskQueue->new;
  # wrap Your::TaskQueue->get
  my $get; $get = sub ($queue) {
    if (my @task = $queue->get) {
      return @task;
    }
    if (my @written = $pipes->is_written) {
      my @ready = $pipes->is_ready(@written);
      $queue->register($_->read) for @ready;
      return $queue->$get;
    } else {
      return;
    }
  };

  while (my @task = $queue->$get) {
    my @ready = $pipes->is_ready;
    $queue->register($_->read) for grep $_->is_written, @ready;
    my $min = List::Util::min($#task, $#ready);
    for my $i (0..$min) {
      # write tasks to pipes which are ready
      $ready[$i]->write($task[$i]);
    }
  }

  $pipes->close;

=head1 DESCRIPTION

B<NOTE>: Parallel::Pipes provides low-level interfaces.
If you are interested in using Parallel::Pipes,
you may want to look at L<Parallel::Pipes::App> instead,
which provides more friendly interfaces.

Parallel processing is essential, but it is also difficult:

=over 4

=item How can we synchronize our workers?

More precisely, how to detect our workers are ready or finished.

=item How can we communicate with our workers?

More precisely, how to collect results of tasks.

=back

Parallel::Pipes tries to solve these problems with C<pipe(2)> and C<select(2)>.

L<App::cpm>, a fast CPAN module installer, uses Parallel::Pipes.
Please look at L<App::cpm|https://github.com/skaji/cpm/blob/master/lib/App/cpm/CLI.pm>
or L<eg directory|https://github.com/skaji/Parallel-Pipes/tree/main/eg> for real world usages.

=begin html

<a href="https://raw.githubusercontent.com/skaji/Parallel-Pipes/main/author/image.png"><img src="https://raw.githubusercontent.com/skaji/Parallel-Pipes/main/author/image.png" alt="image" class="img-responsive"></a>

=end html

=head1 SPAWN MODE

Windows has no C<fork(2)>, so there Parallel::Pipes needs a command that
starts the program again, and runs each worker as a new process:

  my $pipes = Parallel::Pipes->new(5, $work, { spawn => [$^X, $0, @args] });

The workers connect back to the parent over TCP on 127.0.0.1, so the
program must notice that it runs as a worker, and serve tasks instead of
doing its usual work:

  if (Parallel::Pipes->is_worker) {
    Parallel::Pipes->serve($work);
    exit;
  }

L<Parallel::Pipes::App> does this part by itself.

Spawn mode works on other platforms too, with C<fork(2)> and C<exec(2)>,
which is mainly useful for testing a program in it.

Things to keep in mind:

=over 4

=item *

Workers do not inherit the parent's state, as forked ones do. They run the
program from the start until they reach C<serve>, and only know what the
program sets up on the way. So the command has to repeat what makes the
program take that way: C<-I> options for C<@INC>, the absolute path of the
script in case it changes directories, and arguments that C<@ARGV> may no
longer hold. Work that only the parent needs can be skipped in workers
with C<is_worker>.

=item *

The parent passes a port and a random token to each worker in the
environment variable C<PERL_PARALLEL_PIPES_WORKER>, which Parallel::Pipes
removes from C<%ENV> when it is loaded, so the programs a worker runs don't
see it. Nothing is read from a connection before the worker has sent the
token.

=item *

On Windows, a parent can start at most 64 workers. They share the parent's
console, so Ctrl+C stops them together with the parent. When the parent has
no console, as under F<wperl.exe>, the console windows that Windows gives
the workers are hidden.

=back

=head1 METHODS FOR SPAWNED WORKERS

=head2 is_worker

  my $bool = Parallel::Pipes->is_worker;

Returns true in a process that Parallel::Pipes started in spawn mode, until
it calls C<serve>.

=head2 serve

  Parallel::Pipes->serve($work);

Connects to the parent and runs C<$work> for each task it sends, until the
parent closes the connection or is gone. Call C<exit> afterwards.

=head1 ARTIFACT ATTESTATIONS

GitHub Artifact Attestations are generated for release tarballs uploaded to
CPAN. If you care about provenance for the uploaded tarballs, see:

L<https://github.com/skaji/Parallel-Pipes/attestations>

=head1 COPYRIGHT AND LICENSE

Copyright 2016 Shoichi Kaji <skaji@cpan.org>

This library is free software; you can redistribute it and/or modify
it under the same terms as Perl itself.

=cut
