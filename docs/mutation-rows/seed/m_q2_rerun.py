# Kickoff Q2 — the earlier kickoffs' rows the contract asks to re-run against the kickoff-Q2
# PR head: Q1's rows that touch the floor check and the write phase (`m_q1.py`), and kickoff
# N's and P's rows as kickoff Q1 re-expressed them (`m_q1_rerun.py`, rows `n_*` and `p_*`).
#
# Kickoff Q2 changed two lines those files patch: `Wal::scan_all` takes the salvage request,
# and its result is bound `mut`. Two rows substitute that text and are RE-EXPRESSED here;
# every other row is run from its original file, imported below.
#
# Run from the repository root:
#   python3 docs/mutation-rows/seed/m_q2_rerun.py <row>     then run the tests, then
#   git checkout src/ Cargo.toml
#
# Row                               -> status
#   q1_<row> for every row of m_q1.py but the one below     from m_q1.py unchanged
#   q1_floor_instead_of_read_error  (m_q1: floor_instead_of_read_error)  re-expressed
#   n_* (14 rows), p_* (11 rows)                             from m_q1_rerun.py unchanged
#   p_recover_all_after_recover     (m_q1_rerun: same name)  re-expressed
# The k_* and o_* rows of m_q1_rerun.py are not part of the contract's re-run list; they
# still apply textually and can be run from that file.
import importlib.util, os, sys
sys.dont_write_bytecode = True
W='src/wal.rs'
HERE=os.path.dirname(os.path.abspath(__file__))
def load(name):
    spec=importlib.util.spec_from_file_location(name, os.path.join(HERE, name+'.py'))
    m=importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))

SCAN="        let (active, mut seg) = Self::scan_all(dir, bases, config, salvage)?;\n"
def q1_floor_instead_of_read_error():
    sub(W,SCAN,"""        let (active, mut seg) = match Self::scan_all(dir, bases, config, salvage) {
            Ok(v) => v,
            Err(_) if !floor.is_none() => {
                return Err(WalError::BelowAcknowledgedFloor {
                    floor,
                    recovered: Lsn::NONE,
                    tail_state: TailState::Clean,
                });
            }
            Err(e) => return Err(e),
        };
""")
R_SITE="""                .open(dir.join(segment::filename_for(base)))?;
            // §8.1 step 1a (audit F1): release this segment's cached pages
            // before the first read or write on it, sealed and active alike,
            // so recovery reads what the device holds. (The highest file was
            // advised once already, by `discard_incomplete_highest`.) No sync
            // precedes this: step 5 issues the only one.
            segment::drop_cached_pages(&file)?;
"""
R_SCAN="""                config.max_record_size,
                salvage,
            )?;

            if is_active {
                active = Some((file, seg));"""
def p_recover_all_after_recover():
    sub(W,R_SITE,R_SITE.replace("            segment::drop_cached_pages(&file)?;\n",""))
    sub(W,R_SCAN,"                config.max_record_size,\n                salvage,\n            )?;\n            segment::drop_cached_pages(&file)?;\n\n"
                 "            if is_active {\n                active = Some((file, seg));")

ROWS={
 'q1_floor_instead_of_read_error': q1_floor_instead_of_read_error,
 'p_recover_all_after_recover': p_recover_all_after_recover,
}
_q1=load('m_q1')
for row in _q1.ROWS:
    if 'q1_'+row not in ROWS:
        ROWS['q1_'+row]=(lambda r: lambda: load('m_q1').ROWS[r]())(row)
_re=load('m_q1_rerun')
for row in _re.ROWS:
    if row[:2] in ('n_','p_') and row not in ROWS:
        ROWS[row]=(lambda r: lambda: load('m_q1_rerun').ROWS[r]())(row)
if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ROWS:
        print('rows:',' '.join(ROWS)); sys.exit(2)
    ROWS[sys.argv[1]]()
