# Word Frequency Counter

This project is an Erlang-based word frequency counter that processes a text input, splits it into chunks, maps and reduces word counts in a distributed manner, and then outputs the sorted results along with performance metrics.

## Features

- Text input validation
- Text chunking based on input length
- Parallel map processors to count word occurrences in chunks
- Shuffle phase to group counts by word
- Reduce phase to aggregate counts for unique words
- Performance summary including total processing time and word statistics

## Usage

Call the `start/1` function with a non-empty list of characters (string) to initiate the counting process.

Example:

word_counter:start("your input text here").


## Modules and Functions

- `start/1` - Entry point for the word frequency counting program.
- `coordinator_main/1` - Main coordinator function handling all phases.
- `determine_chunk_size/1` - Determines chunk size based on text length.
- `split_into_chunks/2` - Splits text into chunks.
- `mapper_process/2` - Processes chunks to count words.
- `reducer_process/3` - Aggregates counts for each word.
- Additional helper functions for shuffling and counting words.

## Performance

After execution, the system prints the sorted word counts along with total processing time, total words processed, unique words found, and words processed per millisecond.

---
## Acknowledgments

I would like to sincerely thank my supervisor, Professor Amanj Khoramian, for his exceptional guidance, valuable advice, and constant support throughout this research project. His expertise and encouragement were instrumental for the successful completion of this work. I also extend my gratitude to the University of Kurdistan, Sanandaj-Iran, and the Department of Software Engineering for providing the academic environment and resources necessary for my Master of Science studies. Finally, I appreciate the support and collaboration from my colleagues and peers during this journey.

---

## Author Information

**Name:** Hana Najih Mohammed  
**GitHub:** [HannaNajih](https://github.com/HannaNajih)  
**Affiliation:** University of Kurdistan, Sanandaj-Iran  
**Program:** Master of Science, Software Engineering Department


