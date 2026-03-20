using Flowbee.Core.Abstractions;
using Flowbee.Core.Models;

namespace Flowbee.Core.Builder;

/// <summary>
/// Wraps a delegate as an IMessageMapper so callers don't need a full class.
/// </summary>
public sealed class LambdaMapper<TMessage, TEntity> : IMessageMapper<TMessage, TEntity>
{
    private readonly Func<TMessage, MappingContext, TEntity> _fn;

    public LambdaMapper(Func<TMessage, MappingContext, TEntity> fn) => _fn = fn;

    public TEntity Map(TMessage message, MappingContext context) => _fn(message, context);
}
