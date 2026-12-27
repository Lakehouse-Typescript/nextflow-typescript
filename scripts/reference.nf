process DOUBLE {
    tag "$n"
    input:
    val n
    val factor

    output:
    stdout

    script:
    """
    echo \$(( ${n} * ${factor} ))
    """
}

workflow {
    numbers = channel.of(1, 2, 3, 4)
    numbers.map { n -> n % 2 == 0 ? n * n : null }.toList().view { "NFX|map|${it}" }
    numbers.collate(3).toList().view { "NFX|collate|${it}" }
    numbers.filter { n -> n > 2 }.toList().view { "NFX|filter|${it}" }
    channel.empty().toList().view { "NFX|empty|${it}" }
    channel.empty().collect().ifEmpty([9]).view { "NFX|fallback|${it}" }
    channel.of([1, 2], [3, 4]).collect().view { "NFX|collect|${it}" }
    channel.of(1, 1, 2, 1, 3).distinct().toList().view { "NFX|distinct|${it}" }
    channel.of(1, 1, 2, 1, 3).unique().toList().view { "NFX|unique|${it}" }
    channel.of([1, 2], [2, 3], [1, 4]).groupTuple().toList().view { "NFX|groups|${it}" }
    channel.of([1, 5], [2, 6]).join(channel.of([2, 8], [1, 7])).toSortedList { a, b -> a[0] <=> b[0] }.view { "NFX|join|${it}" }
    channel.of(1, 2).combine(channel.of(3, 4)).map { x, y -> 10 * x + y }.toSortedList().view { "NFX|combine|${it}" }
    DOUBLE(numbers, channel.value(2)).map { s -> s.trim().toInteger() }.toSortedList().view { "NFX|double|${it}" }
}
