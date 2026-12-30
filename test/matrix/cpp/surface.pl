#!/usr/bin/perl
# Prints "Class::member" for the public functions declared in the given headers, and the names of the request
# and client options. Namespaces called internal are left out.
# A small declaration scanner is enough: the headers are uniformly formatted and need no preprocessing.
use strict;
use warnings;

my ($text, %seen);

# Parses declarations up to the closing brace of the current scope. $class is empty at namespace level.
sub scope {
    my ($class, $public, $hidden) = @_;
    my ($decl, $parens) = ('', 0);
    while ($text =~ /\G([^(){};:]*)([(){};:]|\z)/gc) {
        my $c = $2;
        $decl .= $1 . $c;
        if    ($c eq '') { return }
        elsif ($c eq '(') { $parens++ }
        elsif ($c eq ')') { $parens-- }
        elsif ($parens) { }
        elsif ($c eq '}') { return }
        elsif ($c eq ':') {
            ($public, $decl) = ($1 eq 'public', '') if $decl =~ /^\s*(public|private|protected):$/;
        } elsif ($c eq ';') {
            record($class, $decl) if $public && !$hidden;
            $decl = '';
        } elsif ($decl =~ /^\s*(?:inline\s+)?namespace\b\s*([\w:]*)/) {
            scope('', 1, $hidden || $1 =~ /internal/);
            $decl = '';
        } elsif ($decl !~ /[()]/ && $decl =~ /\b(class|struct)\s+(?:GOOGLE\w+\s+)?(\w+)\s*(<[^{]*>)?\s*(:[^{]*)?\{$/s) {
            my ($kind, $name) = ($1, $2);
            scope($class ? "${class}::$name" : $name, $kind eq 'struct', $hidden || !$public);
            $decl = '';
        } else {    # function body, enum or initializer
            record($class, $decl) if $public && !$hidden && $decl !~ /^\s*(enum|using)\b/;
            skip();
            $decl = '';
        }
    }
}

sub skip {
    my $depth = 1;
    while ($depth && $text =~ /[{}]/g) { $depth += $& eq '{' ? 1 : -1 }
}

sub record {
    my ($class, $decl) = @_;
    # Every option type names itself with one of these static functions or, for client options, has a Type.
    return found($class) if $class && $decl =~ /\b(well_known_parameter_name|header_name|option_name|name|prefix)\s*\(\)|\busing Type =/ && $decl !~ /\bconst&|\)\s*const\b/;
    1 while $decl =~ s/^(\s*template\s*)<[^<>]*>/$1/s || $decl =~ s/^(\s*template\s*<.*?)<[^<>]*>/$1/s;
    return if $decl =~ /^\s*(friend|using|typedef|static_assert)\b|=\s*delete|\boperator\b/;
    return unless $decl =~ /(~?\w+)\s*\(/;
    my $name = $1;
    return if $name =~ /^~/ || $class =~ /(^|::)\Q$name\E$/;
    found($class ? "${class}::$name" : $name);
}

sub found { print "$_[0]\n" unless $seen{$_[0]}++ }

for my $file (@ARGV) {
    open my $in, '<', $file or die "$file: $!";
    local $/;
    $text = <$in>;
    $text =~ s{/\*.*?\*/|//[^\n]*}{}gs;
    $text =~ s/"(?:[^"\\]|\\.)*"/""/g;
    $text =~ s/'(?:[^'\\]|\\.)'/' '/g;
    $text =~ s/^\s*#(?:[^\n]*\\\n)*[^\n]*//gm;
    $text =~ s/GOOGLE_CLOUD_CPP_DEPRECATED\s*\([^()]*\)//g;
    $text =~ s/\[\[.*?\]\]//gs;
    $text =~ s/^GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_(BEGIN|END)$//gm;
    pos($text) = 0;
    scope('', 1, 0);
}
