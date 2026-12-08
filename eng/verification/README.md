# External consumer and NativeAOT probes

These two executables, built for .NET 10 and .NET 11, share application code in
`Runic.ExternalConsumer`, outside both DynamicData namespaces. One imports the
Primitives flavor; the other imports the System.Reactive flavor. They are excluded
from the production solution and package output.

The probes check ordered cache binding, property-driven resorting, zero-sized
viewports and their total-count metadata, nested property observation with a
numeric conversion, observer detachment, disposal of transformed owned rows,
and the modern virtual-context `Switch` overload's return-type inference and
source handoff. The specialized `Switch` deliberately returns a base keyed
changeset; it does not preserve virtualization metadata. Applications needing
per-presentation ordering should switch keyed feeds before `SortAndVirtualize`.

Compile checks alone do not prove that C# selected the specialized `Switch`:
the executable also checks the inferred observable element type.

On the Runic desktop, use the SDK workspace's locked Nix shell. The script runs
sequentially, with MSBuild limited to two nodes and parallel project builds
disabled. Native compilation also uses the SDK's `IlcSingleThreaded` option.
`compile` checks both flavors for `net10.0` and `net11.0` against the default
Primitives 10.4.1; `managed` also executes those four consumers. `native`
publishes and executes them with NativeAOT using the supplied host runtime ID.
Native execution must happen on the target operating system and architecture.

```sh
direnv exec /home/viktor/Development/RunicArtifex/runic-sdk bash eng/verification/verify-consumers.sh compile
direnv exec /home/viktor/Development/RunicArtifex/runic-sdk bash eng/verification/verify-consumers.sh managed
df -h . /tmp
direnv exec /home/viktor/Development/RunicArtifex/runic-sdk bash eng/verification/verify-consumers.sh native linux-x64
```

Inspect all warnings in the native publish logs. No trimming/AOT warnings are
suppressed, and no reflection preservation roots are added to conceal a library
failure. Native success establishes these exercised paths only, rather than
compatibility of every operator, model shape or platform. The property expression
paths deliberately execute in the native binary; analyzer flags alone do not
establish that they work.

The script writes build/run logs and native executables to the ignored
`artifacts/verification/` directory; remove them when finished. It does not run
the repository's complete test matrix, publish packages or create releases.
