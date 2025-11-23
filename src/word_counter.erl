-module(word_counter).      % دەبێت ناوی ماژولەکەمان بەم ناوە بێت
-export([start/1]).         % ئەم فەنگشنە لە دەرەوەی ماژولەکە بانگ کراوە
%فەنگشنی سەرەکی بۆ چوونەژورەوەی پرۆگرامەکە
start(Text) when is_list(Text), Text =/= [] ->          % چێکی دەکەین ئایا ورودی خاڵی نیە؟
    io:format("Starting word frequency counter...~n"),  % مەسجی سەرەتا چاپ بکە
    io:format("Input text: ~p~n", [Text]),              % ئەو تێکستەی داخلمان کرد  چاپی بکە
    coordinator_main(Text);                             % بانگکردنەوەی فەنگشنی سەرەکی بۆ ئەنجام دانی هەمو فەیسەکانی پرۆژەکە، بە ئارگومانی تێکس 

start(_) ->                                             % کاتیک ورودیەکی اشتبامان هەیە، ئینپوتێکی نەگونجاومان هەیە
    io:format("Error: Input must be a non-empty string~n"), % خەتاکە پرینت دەکەین
    error(invalid_input).                                   
% ئەم فەنگشنە دڵی دیستریبیوتد سیستمی ماپ ڕیدیوسە، هەموو کارە گرنگەکان لێرە ئەنجام دەدرێت
coordinator_main(Text) ->
    StartTime = erlang:system_time(millisecond),  % کاتی دەسپێکی رەن بوونی پرۆسەکە تۆمار دەکات
    %% قۆناغی یەکەم: ناساندن
    io:format("~n  PHASE 1: INITIALIZATION ~n"),   % ناوی قۆناغەکە پرینت دەکەین
    ChunkSize = determine_chunk_size(Text),             % بریاردان لە سایزی پارچەکە بە پێی لێنگسی  تێکستە داخل کراوەکە 
    Chunks = split_into_chunks(Text, ChunkSize),        % تێکستەکە بەش دەکەین بۆ جەند وشە
    io:format("Text split into ~p chunks of ~p words each: ~p~n",
              [length(Chunks), ChunkSize, Chunks]),     % زانیاری دەربارەی چەنکەکان (پارچەکان)

    %% قۆناغی دووەم : ماپ کردن
    io:format("~n  PHASE 2: MAP PHASE  ~n"),       
    MapperPids = spawn_mappers(self(), Chunks),         % هەر پرۆسیسیکی ماپکردن تایبەت دروست دەکەین بە هەر جەنکیک لە دەیتا
    io:format("Spawned ~p mapper processes~n", [length(MapperPids)]), % ژمارەی پرۆسشیسە ماپەرەکان چاپ دەکەین
    MapperResults = collect_mapper_results(length(MapperPids), []),   % هەموو ئەنجامەکان کۆدەکەینەوە
    io:format("Collected mapper results: ~p~n", [MapperResults]),     % ئەنجامەکان جاپ دەکەین

    %% بە گروپ کردنی وشەکان
    %%  و  بەوشە بێوێنەکان دەژمەڕیتSHUFFLEقۆناغی سێیەم : شەفڵ
    io:format("~n PHASE 3: SHUFFLE PHASE ~n"),    % ناوی قۆناغەکە چاپ دەکات
    ShuffledData = shuffle_data(MapperResults),         % ئەنجامەکانی ماپ کردنەکان دەخاتە ناو ئەم ڤاریەبڵەوە
    io:format("Shuffled data (grouped by word): ~p~n", [ShuffledData]), % ئەنجامە بە گروپ کراوەکان چاپ دەکات
    UniqueWords = length(ShuffledData),                 % ژمارەی وشە بێ وێنەکان دەنوسێت
    io:format("Found ~p unique words~n", [UniqueWords]),% وشە بێ وێنەکە چاپ دەکات

    %% ژماردنی وشەکان و ڕێژەی دوبارە بونەوەیان REDUCE قۆناغی چوارەم 
    io:format("~n PHASE 4: REDUCE PHASE ~n"),    
    ReducerPids = spawn_reducers(self(), ShuffledData), % پرۆسێسی پرۆدیوسەر دروست دەکات بۆ هەر وشەیەکی بێ وێنە 
    io:format("Spawned ~p reducer processes~n", [length(ReducerPids)]), % ژمارەی ریدیوسەرەکە چاپ دەکەین
    ReducerResults = collect_reducer_results(length(ReducerPids), []),  %ئەنجامە ریدیوسەر کۆ دەکەینەوە
    io:format("Collected reducer results: ~p~n", [ReducerResults]),     % ئەنجامەکان چاپ دەکەین

    %% قۆناگی پێنجەم خروجی کۆتایی
    io:format("~n PHASE 5: FINAL OUTPUT  ~n"),   
    SortedResults = lists:sort(ReducerResults),         % ئەنجامەکان بە پێی رێزبەندی ئەبجەدی ڕیز دەکات

    %%  پوختەی کارای پرۆگرامەکەمان
    EndTime = erlang:system_time(millisecond),          % تۆمار کردنی کۆتای هاتنی رەن بوونی پرۆگرامەکەمان
    TotalTime = EndTime - StartTime,                    % کاتی گشتی رەن بوون و تەواو بونی پرۆگرامەکەمان
    TotalWords = count_total_words(SortedResults),      % ژماردنی ئەو وشانەی کە بەرەسی کراون و پشکنراون
    io:format("Final sorted results: ~p~n", [SortedResults]),           % ئەنجامی کۆتای پرینت دەکەین
    io:format("~n=== PERFORMANCE SUMMARY ===~n"),                        
    io:format("Total processing time: ~p ms~n", [TotalTime]),            % کاتەکە چاپ دەکەین
    io:format("Total words processed: ~p~n", [TotalWords]),              %هەموو وشەکان چاپ دەکەین
    io:format("Unique words found: ~p~n", [UniqueWords]),                %وشە بێ وێنەکان جاپ دەکەین
    io:format("Words per millisecond: ~.2f~n", [TotalWords / max(1, TotalTime)]), % پێوانەی کارای پرۆگرامەکەمان پرینت دەکەین
    SortedResults. % Return final results
% سەرپەرشتی چەنکەکانی داتا (داتا پارچەکراوەکانمان)
% بەپێی درێژی تێکست قەبارەی پارچەکان دیاری دەکات
determine_chunk_size(Text) ->
    WordCount = length(string:tokens(Text, " ")), % ژمارەی وشەکان لە ناو تێکستی پیدراو لە لایەن یوزەرەوە وەردەگرین 
    case WordCount of
        N when N =< 10   -> 3;   % ئەگەت تێکستەکە لە ١٠ وشە و کەمتر بوو بیکە بە ٣ بەشەوە 
        N when N =< 50   -> 5;   % ئەگەر مەتنەکە لە ٥٠ وشە و گەورە تر پیک هاتبووبیکە بە ٥ پارجەوە 
        N when N =< 200  -> 10;  
        _                -> 15   
    end.
% تیکستەکە لیک جیا بکەرەوە و بەش بەشی بکە بە پێی سایزی هەڵبژێراوە 
split_into_chunks(Text, ChunkSize) ->
    AllWords = string:tokens(Text, " \t\n\r"),   
    chunk_words(AllWords, ChunkSize, []).        %  بە شێوەیەکی بازگەشتی گروپی تێکستەکە بکە بە چەند پارچەیەک- چەنک

% یارمەتیدەرێکی بازگەشتی بۆ دروست کردنی پارچەی داتاکە -جەنکەکان 
chunk_words([], _ChunkSize, Acc) ->
    lists:reverse(Acc);                          %  لە حالەتی بەیسدا: کە هیچ وشەیەک نەماوە ریڤێرسمان بۆ بگێرەوە
chunk_words(Words, ChunkSize, Acc) ->
    {Chunk, Remaining} = take_words(Words, ChunkSize, []), %  چەنکی ئەوەندە ژمارە وەربگرە
    ChunkString = string:join(Chunk, " "),                 %  ئەو چەنکانەی هەمانە پیکەوەیان بلکینەوە وەکو سترینگێکەوە
    chunk_words(Remaining, ChunkSize, [ChunkString | Acc]).%  دیسان بازگەشتیانە کار بکە بۆ ئەو وشانەی کە ماون
% بچۆ بەپێی ئەوەنە وشەی کە لە تیکستەکەیا هەمانە 
take_words(Words, 0, Acc) ->
    {lists:reverse(Acc), Words};     % بەیس کەیس: بە وەرگرتنی ئەوەنە وشە، و ڕیتێرن کردنەوەیان
take_words([], _N, Acc) ->
    {lists:reverse(Acc), []};        %  بەیس کەیس: وشەی تر نەماوە، ئەوەی هەمانە ریتیرنیان بکەرەوە
take_words([Word | Rest], N, Acc) when N > 0 ->
    take_words(Rest, N - 1, [Word | Acc]). % چەنە وشە ماون وەریان گرە و لە ژمارەی وشەکان کەم کەرەوە لەگەل وەرگرتنی هەر  وشەیەک دانەیەک
%دانەیەک لە لیستەکە کەم دەکەینەوە
% فەنگشنی ماپەر بۆ هەر چەنکێک لە تێکست
mapper_process(Coordinator, TextChunk) ->
    io:format("Mapper ~p processing chunk: ~p~n", [self(), TextChunk]), % زانیارییەکانی بە ماپ کردنەکان چاپ دەکەین
    try
        Words = string:tokens(TextChunk, " \t\n\r"),   % دابەش کردنی هەر چەنکێک بۆ وشە
        CleanedWords = [clean_word(W) || W <- Words, W =/= ""], % هەر وشەیەک کلین کە، واتا ئەگەر سپەیس یان دۆت یان کۆمای پیوەیە لای بە
        FilteredWords = [W || W <- CleanedWords, W =/= ""],     % وشە بەتاڵەکان لاببە
        WordTuples = [{W, 1} || W <- FilteredWords],            % {word,1}, وشەکە دەنوسین لەگەل ژمارەی دوبارە بونەوەی وشەکە دەنوسین
        Coordinator ! {mapper_result, self(), WordTuples}       % ئەنجامەکان دەنێرینەوە بۆ میسۆدی سەرەکی coordinator
    catch
        _:Reason ->                                             % ئەگەرئیرۆرمان هەبیت لیرە دەیگرین و نیشانی دەدەین
            io:format("Mapper ~p error: ~p~n", [self(), Reason]), 
            Coordinator ! {mapper_result, self(), []}             
    end.
% وردەکاری پاک کردنەوەی وشەکان
clean_word(Word) ->
    Cleaned = re:replace(Word, "[,.!?;:\"'()\\[\\]{}]", "", [global, {return, list}]), 
    string:to_lower(Cleaned).                                                          % هەمو پیتەکانی وشەکە دەکەین بە سمۆڵ
%%وردەکاری ریدیوسەر 
% فەنگسنی ریدیوس ، پرۆسیسی وشەکە دەکەت ، و ژمارەی ئەو وشەیەش بررسی دەکەت
reducer_process(Coordinator, Word, CountList) ->
    try
        TotalCount = lists:sum(CountList),           % ژمارەی دوبارە بونەوەی هەر وشەیەک کۆ دەکاتەوە
        Result = {Word, TotalCount},                 % {word,total} ، تەپلی لەم شێوەیە دروست  دەکات
        Coordinator ! {reducer_result, self(), Result} % ئەنجامەکان دەنێرێتەوە بۆ coordinator
    catch
        _:Reason ->                                  % ئەگەر ئیرۆر روو بدات بەم شێوەیە هاندڵی دەکات
            Coordinator ! {reducer_result, self(), {Word, 0}} % سفر ڕیتێرن دەکاتەوە
    end.
%  ئەنجامەکانی ماپکردنەکان کۆدەکاتەوە تاکو هەمویان بە تەواوی وەردەگرێت
collect_mapper_results(0, Acc) -> Acc; % Base: no more expected, return accumulator
collect_mapper_results(Expected, Acc) ->
    receive
        {mapper_result, _Pid, Result} ->                   % چاوەڕێی ئەنجامی ماپکردنەکە
            collect_mapper_results(Expected - 1, Result ++ Acc) %  ئەدی دەکەین بۆ ئاکیوملەیتەرەکە و بازگشتی دەکەینەوە
    after 10000 ->                                         % ئەگەر دوای دە سانیە هیچ نەهات ئەم نوسینە نیشان بدات لە تێرمینال
        io:format("Timeout waiting for mapper results (~p left)~n", [Expected]),
        Acc                                                % Return what we have
    end.
% هەموو ئەنجامەکانی ریسیوسەر کۆ بەرەوە و لیر نیشانیان بدە
collect_reducer_results(0, Acc) -> Acc; % بەیس کەیس
collect_reducer_results(Expected, Acc) ->
    receive
        {reducer_result, _Pid, Result} ->                 
            collect_reducer_results(Expected - 1, [Result | Acc]) % بەشێوەیەکی ریکیرسیڤ هەموو ئەنجامەکان دانە بە دانە وەرگبگرەوە
    after 10000 ->
        io:format("Timeout waiting for reducer results (~p left)~n", [Expected]),
        Acc
    end.
% Spawn a mapper process for each chunk
spawn_mappers(Coordinator, Chunks) ->
    [spawn(fun() -> mapper_process(Coordinator, C) end) || C <- Chunks].
% Spawn a reducer process for each unique word
spawn_reducers(Coordinator, ShuffledData) ->
    [spawn(fun() -> reducer_process(Coordinator, W, Cs) end) || {W, Cs} <- ShuffledData].
% Shuffle phase: group mapper results by word, قۆناغی شەفل کردن: بە گروپکردنی ئەنجامی ماپکردنەکان
shuffle_data(MapperResults) ->
    Dict = group_by_word(MapperResults, dict:new()), %  ریسولتی ماپکردنەکان دەکەین بە گروپdictبە بەکار هینانی 
    lists:sort(dict:to_list(Dict)).                  % دواتر دەیگۆرین بە لیستیک و سۆرتیان دەکەین
% میتۆدی یارمەتیدەر، بۆ بە گروپ کردنی ئەو وسانەی کە جەند جاریک دوبارە بونەتەوە
group_by_word([], Dict) -> Dict; % Base:هیج ئەنجامیک نەماوە هەمووی تەواو بوە
group_by_word([{Word, Count} | Rest], Dict) ->
    Updated = dict:append(Word, Count, Dict), % ئەو وشانە دەکەین کە لە ناو لیستەکە دەبێت هەبنAppend
    group_by_word(Rest, Updated).             % بەشێوەیەکی بازگەشتی بۆ وشەکانی تر هەمان شت ئەنجام دەدەین تا تواو دەبن
% هەموو وشەکان دەژمیرین و چاپیان دەکەین
count_total_words(Results) ->
    lists:sum([C || {_W, C} <- Results]). % ژماردنەکان دەکەین و دوبارەکان کۆ دەکەینەوە