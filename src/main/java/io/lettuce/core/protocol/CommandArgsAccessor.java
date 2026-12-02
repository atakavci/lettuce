package io.lettuce.core.protocol;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import io.lettuce.core.protocol.CommandArgs.CharArrayArgument;
import io.lettuce.core.protocol.CommandArgs.KeyArgument;
import io.lettuce.core.protocol.CommandArgs.ProtocolKeywordArgument;
import io.lettuce.core.protocol.CommandArgs.SingularArgument;
import io.lettuce.core.protocol.CommandArgs.StringArgument;

/**
 * Accessor for first encoded key, first string, first {@link Long integer}, first keyword and key arguments of
 * {@link CommandArgs}. This class is part of the internal API and may change without further notice.
 *
 * @author Mark Paluch
 * @since 4.4
 */
public class CommandArgsAccessor {

    /**
     * Get the first encoded key for cluster command routing.
     *
     * @param commandArgs must not be null.
     * @return the first encoded key or {@code null}.
     */
    @SuppressWarnings("unchecked")
    public static <K, V> ByteBuffer encodeFirstKey(CommandArgs<K, V> commandArgs) {

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof CommandArgs.KeyArgument) {
                return commandArgs.codec.encodeKey(((CommandArgs.KeyArgument<K, V>) singularArgument).key);
            }
        }

        return null;
    }

    /**
     * Get the first {@link String} argument.
     *
     * @param commandArgs must not be null.
     * @return the first {@link String} argument or {@code null}.
     */
    @SuppressWarnings("unchecked")
    public static <K, V> String getFirstString(CommandArgs<K, V> commandArgs) {

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof StringArgument) {
                return ((StringArgument) singularArgument).val;
            }
        }

        return null;
    }

    /**
     * Get the first {@code char[]}-array argument.
     *
     * @param commandArgs must not be null.
     * @return the first {@link String} argument or {@code null}.
     */
    @SuppressWarnings("unchecked")
    public static <K, V> char[] getFirstCharArray(CommandArgs<K, V> commandArgs) {

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof CharArrayArgument) {
                return ((CharArrayArgument) singularArgument).val;
            }
        }

        return null;
    }

    /**
     * Get the all {@link String} arguments.
     *
     * @param commandArgs must not be null.
     * @return the first {@link String} argument or {@code null}.
     * @since 6.0
     */
    public static <K, V> List<String> getStringArguments(CommandArgs<K, V> commandArgs) {

        List<String> args = new ArrayList<>();

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof StringArgument) {
                args.add(((StringArgument) singularArgument).val);
            }
        }

        return args;
    }

    /**
     * Get the all {@code char[]} arguments.
     *
     * @param commandArgs must not be null.
     * @return the first {@link String} argument or {@code null}.
     * @since 6.0
     */
    public static <K, V> List<char[]> getCharArrayArguments(CommandArgs<K, V> commandArgs) {

        List<char[]> args = new ArrayList<>();

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof CharArrayArgument) {
                args.add(((CharArrayArgument) singularArgument).val);
            }

            if (singularArgument instanceof StringArgument) {
                args.add(((StringArgument) singularArgument).val.toCharArray());
            }
        }

        return args;
    }

    /**
     * Get the first {@link Long integer} argument.
     *
     * @param commandArgs must not be null.
     * @return the first {@link Long integer} argument or {@code null}.
     */
    @SuppressWarnings("unchecked")
    public static <K, V> Long getFirstInteger(CommandArgs<K, V> commandArgs) {

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof CommandArgs.IntegerArgument) {
                return ((CommandArgs.IntegerArgument) singularArgument).val;
            }
        }

        return null;
    }

    /**
     * Get the first argument if it is a keyword.
     *
     * @param commandArgs must not be null.
     * @return the first argument if it is a {@link CommandKeyword} or {@link CommandType}, {@code null} otherwise.
     * @since 8.0
     */
    public static <K, V> ProtocolKeyword getFirstKeyword(CommandArgs<K, V> commandArgs) {

        if (commandArgs.singularArguments.isEmpty()) {
            return null;
        }

        SingularArgument first = commandArgs.singularArguments.get(0);
        return first instanceof ProtocolKeywordArgument ? ((ProtocolKeywordArgument) first).protocolKeyword : null;
    }

    /**
     * Get all key arguments in the order they were added.
     *
     * @param commandArgs must not be null.
     * @return the key arguments, empty if there are none.
     * @since 8.0
     */
    @SuppressWarnings("unchecked")
    public static <K, V> List<K> getKeys(CommandArgs<K, V> commandArgs) {

        List<K> keys = new ArrayList<>(2);

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof KeyArgument) {
                keys.add(((KeyArgument<K, V>) singularArgument).key);
            }
        }

        return keys;
    }

    /**
     * Get all key arguments in their byte-encoded representation, in the order they were added.
     *
     * @param commandArgs must not be null.
     * @return the byte-encoded key arguments, empty if there are none.
     * @since 8.0
     */
    @SuppressWarnings("unchecked")
    public static <K, V> List<ByteBuffer> encodeKeys(CommandArgs<K, V> commandArgs) {

        List<ByteBuffer> keys = new ArrayList<>(2);

        for (SingularArgument singularArgument : commandArgs.singularArguments) {

            if (singularArgument instanceof KeyArgument) {
                KeyArgument<K, V> keyArgument = (KeyArgument<K, V>) singularArgument;
                keys.add(keyArgument.codec.encodeKey(keyArgument.key));
            }
        }

        return keys;
    }

}
