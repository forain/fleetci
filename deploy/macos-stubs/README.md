# Link stubs for macOS

Lists of the few functions that `fleet-worker` uses from two macOS system
libraries. They let a Linux machine link the macOS programs without Apple's
SDK; the real libraries come with every Mac. If a build stops with an
undefined symbol from IOKit or CoreFoundation, add its name here.
