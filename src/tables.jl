# Tables.jl adapters and the batch and row readers used by the public API.

using Tables

# ---------------------------------------------------------------------------
# 1. Eager reading — CSV.read
# ---------------------------------------------------------------------------
# Keep the Tables.jl methods here so the structural parser remains independent
# of Tables.jl.

Tables.istable(::Type{ParsedTable}) = true
Tables.columnaccess(::Type{ParsedTable}) = true
Tables.columns(t::ParsedTable) = t
Tables.columnnames(t::ParsedTable) = names(t)
Tables.getcolumn(t::ParsedTable, i::Int) = columns(t)[i]
Tables.getcolumn(t::ParsedTable, nm::Symbol) = t[nm]
Tables.rowcount(t::ParsedTable) = t.nrows
Tables.schema(t::ParsedTable) =
    Tables.Schema(names(t), Type[eltype(c) for c in columns(t)])

# ---------------------------------------------------------------------------
# 2. The batch schema — CSV.Chunks
# ---------------------------------------------------------------------------
# Every cell of every selected column is validated before the first batch, one
# window at a time. That is what gives each batch the same column types,
# missingness, and settled text width. A sample cannot give this guarantee.

# Settle the batch schema in place over one window: `types[q]` is promoted until
# every cell of the window parses, `allowmissing[q]` records whether column q can
# hold `missing` (an empty or sentinel cell, a short row, or — for a requested
# type — an invalid cell that the parse will report and leave missing), and
# `maxlens[q]` grows to the longest text value. All three carry from window to
# window: they only grow.
#
# Each chunk validates every selected column while its bytes are in cache, and
# the chunks validate in parallel. They all start from the window's incoming
# types, and each widens a column only as far as its own cells need. Widening
# keeps every value a narrower type accepted, so the window's type is the join
# of the chunks' types, whatever the chunk order. Microseconds are the one
# exception: they cannot hold every nanosecond value, so a chunk that settled
# at nanoseconds is checked again when its window widens to microseconds.
function settlebatchschema!(types::Vector{Type}, buf, chunks, plan::ColumnPlan,
                            maxlens::Vector{Int}, allowmissing::Vector{Bool};
                            parallel::Bool=false, tasklimit::Int=1)
    nq, nk = length(types), length(chunks)
    checktypes = Vector{Type}(undef, nq)
    requested = Vector{Bool}(undef, nq)
    for q in 1:nq
        d = plan.columns[plan.sources[q]]
        requested[q] = d.parsetype !== nothing
        # a requested narrow type is checked at its own range; a requested
        # string type is checked as text
        checktypes[q] = requested[q] && !_hasstringrequest(d) ?
                        something(accessparsetype(d), types[q]) : types[q]
    end
    settled = Matrix{Type}(undef, nq, nk)
    sawmissing = fill(false, nq, nk)
    lens = zeros(Int, nq, nk)
    settle = k -> _settlechunk!(settled, sawmissing, lens, checktypes, requested, buf,
                                chunks[k], k, plan)
    if parallel && tasklimit > 1 && nk > 1
        _taskforeach(settle, 1:nk, tasklimit)
    else
        foreach(settle, 1:nk)
    end
    for q in 1:nq
        T = checktypes[q]
        for k in 1:nk
            T = promote_kernel(T, settled[q, k])
        end
        if T === _TS_US
            j = plan.sources[q]
            for k in 1:nk
                settled[q, k] === _TS_NS || continue
                T = promote_kernel(T, _settlecolumn(_TS_US, buf, (chunks[k],), j,
                                                    columnopts(plan, j), requested[q],
                                                    false, 0)[1])
            end
        end
        allowmissing[q] |= any(view(sawmissing, q, :))
        maxlens[q] = max(maxlens[q], maximum(view(lens, q, :); init=0))
        # the batch parses with the native (wide) parser; narrowing follows
        requested[q] || (types[q] = T)
    end
    return allowmissing
end

# Validate every selected column of chunk `k`, each from its incoming type.
function _settlechunk!(settled::Matrix{Type}, sawmissing::Matrix{Bool}, lens::Matrix{Int},
                       checktypes::Vector{Type}, requested::Vector{Bool}, buf,
                       ci::ChunkIndex, k::Int, plan::ColumnPlan)
    for q in eachindex(checktypes)
        j = plan.sources[q]
        T, sm, ml = _settlecolumn(checktypes[q], buf, (ci,), j, columnopts(plan, j),
                                  requested[q], false, 0)
        settled[q, k] = T
        sawmissing[q, k] = sm
        lens[q, k] = ml
    end
    return nothing
end

# Validate one column from its current type, re-entering with the promoted
# type from the conflicting row. Range widening from nanoseconds to
# microseconds can reject earlier fractions, so that transition starts over.
# Each entry is monomorphic in `T`. The longest value
# (in output bytes) settles an auto-width string request for the whole window.
function _settlecolumn(::Type{T0}, buf, chunks, j::Int, opts::ValueOpts,
                       requested::Bool, sawmissing::Bool, maxlen0::Int) where {T0}
    T = T0
    k, lr, maxlen = 1, 0, maxlen0
    while true
        T2, sawmissing, k, lr, maxlen = _settlecolumnfrom(T, buf, chunks, j, opts, requested,
                                                          sawmissing, k, lr, maxlen)
        T2 === T && return T, sawmissing, maxlen
        if T === _TS_NS && T2 === _TS_US
            k, lr = 1, 0
        end
        T = T2
    end
end

# The bytes a text cell has after parsing: malformed quoting keeps the raw
# field, escapes collapse, and other cells keep their content span.
@inline function _valuelength(buf::Vector{UInt8}, pos::Int, len::Int, cpos::Int, clen::Int,
                              esc::Bool, st::UInt8, opts::ValueOpts)
    st == CELL_BADQUOTE && return len
    esc || return clen
    return _unescapedlength(buf, cpos, clen, opts.e, opts.cq)
end

function _unescapedlength(buf::Vector{UInt8}, pos::Int, len::Int, e::UInt8, cq::UInt8)
    n = 0
    i = pos
    last = pos + len - 1
    @inbounds while i <= last
        i += (buf[i] == e && i < last && (e != cq || buf[i + 1] == cq)) ? 2 : 1
        n += 1
    end
    return n
end

function _settlecolumnfrom(::Type{T}, buf::Vector{UInt8}, chunks, j::Int, opts::ValueOpts,
                           requested::Bool, sawmissing::Bool, k::Int, lr::Int,
                           maxlen::Int) where {T}
    scratch = _scratchfor(opts)
    @inbounds while k <= length(chunks)
        ci = chunks[k]
        lr = max(lr, ci.firstdatarow)
        tape, rowfirst, rowstartrel, ext = ci.tape, ci.rowfirst, ci.rowstartrel, ci.ext
        start, skip, total = ci.start, ci.delimskip, totalrows(ci)
        first = lr <= total ? Int(rowfirst[lr]) : 0
        while lr <= total
            nextr = Int(rowfirst[lr + 1])
            sp = _span(start, tape, rowstartrel, ext, skip, first, nextr, lr, j)
            first = nextr
            if sp === nothing || sp[2] == 0
                sawmissing = true
                lr += 1
                continue
            end
            pos, len = sp
            cpos, clen, esc, st = cellcontent(buf, pos, len, opts)
            st == CELL_MISSING ||
                (maxlen = max(maxlen, _valuelength(buf, pos, len, cpos, clen, esc, st, opts)))
            if st == CELL_MISSING
                sawmissing = true
            elseif T === String
                # every present cell is a string; only the missing flag matters
            elseif T === Missing
                # a present value under an all-missing seed: promote by detection
                requested && (sawmissing = true)
                requested || return (promote_kernel(Missing, detecttype(buf, pos, len, opts)),
                                     sawmissing, k, lr, maxlen)
            else
                ok = false
                if st == CELL_VALUE && clen > 0
                    ok = _parsecontent(T, buf, cpos, clen, esc, opts, scratch)[2]
                end
                if !ok
                    # an invalid cell under a requested type parses to missing
                    # (with a problem); under an inferred type it promotes
                    requested && (sawmissing = true)
                    if !requested
                        detected = promote_kernel(T, detecttype(buf, pos, len, opts))
                        return (detected === T ? String : detected, sawmissing, k, lr, maxlen)
                    end
                end
            end
            lr += 1
        end
        k += 1
        lr = 0
    end
    return T, sawmissing, k, lr, maxlen
end

# ---------------------------------------------------------------------------
# 3. One chunk at a time — the Tables.Scan predicate pass
# ---------------------------------------------------------------------------
# A filter reads its predicate columns one indexed chunk at a time and keeps
# only the row mask, so the values of one chunk are released before the next
# one parses. The types come from a sample of the row window, so a cell can
# contradict its column's type: the parse then returns nothing instead of
# promoting, and the caller falls back to one parse of the whole window.

struct Batches
    buf::Vector{UInt8}
    chunks::Vector{ChunkIndex}
    names::Vector{Symbol}
    plan::ColumnPlan
    seedtypes::Vector{Type}
    allowmissing::Vector{Bool}
    d::Dialect
    maxproblems::Int
    unclosedquote::Bool
end

# Parse one indexed chunk with the types settled from a sample: a cell that
# contradicts its column's type returns `nothing` instead of a value, and the
# caller decides how to promote.
function tryparsebatch(b::Batches, ci::ChunkIndex, n::Int,
                       rowbase::Int)::Union{Nothing, ParsedTable}
    ncols = length(b.names)
    log = ProblemLog(b.maxproblems)
    nsourcecols = length(b.plan.columns)

    for lr in ci.firstdatarow:(ci.firstdatarow + n - 1)
        nf = nfields(ci, lr)
        if nf != nsourcecols
            grow = rowbase + (lr - ci.firstdatarow) + 1
            sp = fieldspan(ci, lr, nf < nsourcecols ? 1 : nsourcecols + 1)::Tuple{Int, Int}
            _emptyrow(b.buf, ci, nf, sp) || pushrowproblem!(log, grow, sp[1], nsourcecols, nf)
        end
    end
    b.unclosedquote && ci === last(b.chunks) && n == nrows(ci) &&
        pushproblem!(log, 0, 0, length(b.buf), :unclosed_quote,
                       "input ended inside a quoted field")
    pending = PendingProblemLog(b.maxproblems)
    mergeproblems!(pending, log, 1)

    cols = Vector{AbstractVector}(undef, ncols)
    # The caller parses whole chunks in parallel, so this pass is serial: it
    # holds one chunk's predicate columns and releases them before the next.
    for q in 1:ncols
        j = b.plan.sources[q]
        T = b.seedtypes[q]
        opts = columnopts(b.plan, j)
        userprovided = b.plan.columns[j].parsetype !== nothing
        clog = ProblemLog(b.maxproblems)
        col = allocatecolumn(T, n, b.buf, opts.e, b.d.cq)
        conflict = T === Missing ?
            parsecolchunk_missing(b.buf, ci, j, rowbase, opts, userprovided, clog, nothing, 0, n) :
            parsecolchunk!(col, b.buf, ci, j, 0, opts, userprovided, clog, rowbase, nothing, 0, n)
        # a cell that contradicts the sampled type: the caller parses the window
        conflict == 0 || return nothing
        cols[q] = finalizecolumn(T, col, n, b.allowmissing[q]; tasklimit=1)
        mergeproblems!(pending, clog, 1)
    end
    # Workers release each column log as it completes. Rows already use source
    # coordinates, so the one reservoir needs no row offset.
    log = finishproblems(pending, (0,))
    sortproblems!(log)
    return ParsedTable(b.names, cols, n, log.items, log.dropped)
end

# ---------------------------------------------------------------------------
# 4. Row streaming — CSV.Rows
# ---------------------------------------------------------------------------
# Iteration returns small row views over the index. A cell is parsed only when
# the caller reads it.

struct _IndexedRows
    name::String
    buf::Vector{UInt8}
    chunks::Vector{ChunkIndex}
    names::Vector{Symbol}
    lookup::Dict{Symbol, Int}
    opts::ValueOpts
    colopts::Union{Nothing, Vector{ValueOpts}}
    d::Dialect
end

_IndexedRows(buf, chunks, names, lookup, plan::ColumnPlan, d, source::String="") =
    _IndexedRows(source, buf, chunks, names, lookup, plan.opts, plan.colopts, d)

Tables.istable(::Type{_IndexedRows}) = true
Tables.rowaccess(::Type{_IndexedRows}) = true
Tables.rows(r::_IndexedRows) = r
Tables.schema(r::_IndexedRows) =
    Tables.Schema(r.names, fill(Union{DataString, Missing}, length(r.names)))

_rowopts(r::_IndexedRows, j::Int) =
    r.colopts === nothing ? r.opts : @inbounds(r.colopts[j])

# DataString's view word has an Int32 offset. Rows and lazy columns retain
# the source buffer with no copy. For a long cell beyond that absolute offset,
# copy only the cell into a private backing buffer. The returned value owns the
# buffer, so separate rows and concurrent consumers do not share mutable state.
@inline function _compactview(buf::Vector{UInt8}, pos::Int, len::Int,
                             viewoffsetlimit::Int=Int(typemax(Int32)))
    len <= INLINE_MAX &&
        return DataString(inline_payload(buf, pos, len), EMPTY_BYTES)
    pos - 1 <= viewoffsetlimit &&
        return DataString(view_payload(buf, pos, len, 0, pos - 1), buf)
    bytes = Vector{UInt8}(undef, len)
    copyto!(bytes, 1, buf, pos, len)
    return DataString(view_payload(bytes, 1, len, 0, 0), bytes)
end

struct _IndexedRow <: Tables.AbstractRow
    r::_IndexedRows
    ci::ChunkIndex
    localrow::Int
    rownumber::Int
end

Base.eltype(::Type{_IndexedRows}) = _IndexedRow
Base.IteratorSize(::Type{_IndexedRows}) = Base.SizeUnknown()

function Base.iterate(r::_IndexedRows, state=(1, nothing, 1))
    chunkidx, lr, rownum = state
    while chunkidx <= length(r.chunks)
        ci = r.chunks[chunkidx]
        localrow = lr === nothing ? ci.firstdatarow : lr
        if localrow <= totalrows(ci)
            return _IndexedRow(r, ci, localrow, rownum),
                   (chunkidx, localrow + 1, rownum + 1)
        end
        chunkidx += 1
        lr = nothing
    end
    return nothing
end

Base.length(row::_IndexedRow) = length(getfield(row, :r).names)
Base.propertynames(row::_IndexedRow) = getfield(row, :r).names
Tables.columnnames(row::_IndexedRow) = getfield(row, :r).names
Tables.getcolumn(row::_IndexedRow, j::Int) = row[j]
Tables.getcolumn(row::_IndexedRow, nm::Symbol) = row[nm]

# Untyped access: Union{DataString, Missing} — a lazy view. Short cells
# are inline payloads, long cells view the input buffer (zero-copy); an
# escaped cell unescapes into a small owned buffer that the DataString
# then views. No String allocation on the plain path.
function Base.getindex(row::_IndexedRow, j::Int)
    r = getfield(row, :r)
    @boundscheck checkbounds(r.names, j)
    sp = fieldspan(getfield(row, :ci), getfield(row, :localrow), j)
    sp === nothing && return missing
    pos, len = sp
    len == 0 && return missing
    cpos, clen, esc, st = cellcontent(r.buf, pos, len, _rowopts(r, j))
    st == CELL_VALUE || return missing
    return _cellstring(r, j, cpos, clen, esc)
end

# The DataString for cell `j`'s content span, as `cellcontent` reports it.
@inline function _cellstring(r::_IndexedRows, j::Int, cpos::Int, clen::Int, esc::Bool)
    buf = r.buf
    if esc
        opts = _rowopts(r, j)
        inl = _unescape_inline(buf, cpos, clen, opts.e, r.d.cq)
        inl === nothing || return DataString(inl, EMPTY_BYTES)
        own = UInt8[]
        n = _unescape_append!(own, buf, cpos, clen, opts.e, r.d.cq)
        return _compactview(own, 1, n)
    end
    return _compactview(buf, cpos, clen)
end

Base.getindex(row::_IndexedRow, nm::Symbol) = row[getfield(row, :r).lookup[nm]]
function Base.getproperty(row::_IndexedRow, nm::Symbol)
    r = getfield(row, :r)
    return haskey(r.lookup, nm) ? row[nm] : getfield(row, nm)
end

# Typed access on demand — the CSV.Rows `parse(T, row, i)` pattern.
function _typedvalue(::Type{String}, row::_IndexedRow, j::Int)
    x = row[j]
    return x === missing ? missing : String(x)
end

function _typedvalue(::Type{T}, row::_IndexedRow, j::Int) where {T}
    if _stringsink(T)   # a requested string type: the view, converted per cell
        x = row[j]
        return x === missing ? missing : _rowstring(T, x)
    end
    r = getfield(row, :r)
    @boundscheck checkbounds(r.names, j)
    sp = fieldspan(getfield(row, :ci), getfield(row, :localrow), j)
    sp === nothing && return missing
    pos, len = sp
    len == 0 && return missing
    opts = _rowopts(r, j)
    cpos, clen, esc, st = cellcontent(r.buf, pos, len, opts)
    (st == CELL_VALUE && clen > 0) || return missing
    v, ok = _parsecontent(T, r.buf, cpos, clen, esc, opts)
    return ok ? v : missing
end

_typedvalue(::Type{T}, row::_IndexedRow, nm::Symbol) where {T} =
    _typedvalue(T, row, getfield(row, :r).lookup[nm])
