#if !NET5_0_OR_GREATER
namespace System.Runtime.CompilerServices
{
    /// <summary>
    /// Compiler polyfill enabling <c>init</c> accessors and positional records on <c>net462</c>/<c>netstandard2.0</c>.
    /// </summary>
    internal static class IsExternalInit
    {
    }
}
#endif
