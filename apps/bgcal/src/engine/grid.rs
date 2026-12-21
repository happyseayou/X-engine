//! Dense channel-major storage. An additional coarse-delay state at the same
//! baseline and bin is rare, but must never overwrite the first fit.
use super::{State, MAX_REFERENCE_CELLS};
use anyhow::{ensure, Result};
use std::collections::BTreeMap;

pub(super) struct Grid<T> {
    primary: Vec<Option<(State, T)>>,
    extra: BTreeMap<(usize, State), T>,
    len: usize,
}

impl<T> Grid<T> {
    pub fn new() -> Self {
        Self {
            primary: Vec::new(),
            extra: BTreeMap::new(),
            len: 0,
        }
    }
    pub fn allocate(&mut self, n: usize) {
        if self.primary.is_empty() {
            self.primary.resize_with(n, || None);
        }
        debug_assert_eq!(self.primary.len(), n);
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn get(&self, ix: usize, state: State) -> Option<&T> {
        let (s, v) = self.primary.get(ix)?.as_ref()?;
        if *s == state {
            Some(v)
        } else {
            self.extra.get(&(ix, state))
        }
    }
    pub fn get_mut(&mut self, ix: usize, state: State) -> Option<&mut T> {
        let (s, v) = self.primary.get_mut(ix)?.as_mut()?;
        if *s == state {
            Some(v)
        } else {
            self.extra.get_mut(&(ix, state))
        }
    }
    pub fn get_or_insert(
        &mut self,
        ix: usize,
        state: State,
        init: impl FnOnce() -> T,
    ) -> Result<&mut T> {
        let slot = &mut self.primary[ix];
        if slot.is_none() {
            ensure!(
                self.len < MAX_REFERENCE_CELLS,
                "background fit memory budget exceeded"
            );
            self.len += 1;
            return Ok(&mut slot.insert((state, init())).1);
        }
        let (s, v) = slot.as_mut().unwrap();
        if *s == state {
            return Ok(v);
        }
        use std::collections::btree_map::Entry;
        Ok(match self.extra.entry((ix, state)) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                ensure!(
                    self.len < MAX_REFERENCE_CELLS,
                    "background fit memory budget exceeded"
                );
                self.len += 1;
                e.insert(init())
            }
        })
    }
    pub fn iter(&self) -> impl Iterator<Item = (usize, State, &T)> {
        self.primary
            .iter()
            .enumerate()
            .filter_map(|(ix, slot)| slot.as_ref().map(|(s, v)| (ix, *s, v)))
            .chain(self.extra.iter().map(|(&(ix, s), v)| (ix, s, v)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_band_sixteen_inputs_fit_with_a_bounded_state_budget() {
        let mut grid = Grid::new();
        let cells = super::super::all_pairs(16).len() * 4096;
        assert_eq!(cells, 491520);
        grid.allocate(cells);
        let base = State { coarse_i: 0, coarse_j: 0 };
        let other = State { coarse_i: 1, coarse_j: 0 };
        for i in 0..cells {
            grid.get_or_insert(i, base, || ()).unwrap();
        }
        for i in 0..MAX_REFERENCE_CELLS - cells {
            grid.get_or_insert(i, other, || ()).unwrap();
        }
        assert!(grid.get_or_insert(cells - 1, other, || ()).is_err());
        assert_eq!(grid.len(), MAX_REFERENCE_CELLS);
    }
    #[test]
    fn distinct_delay_states_share_a_bin_but_not_a_fit() {
        let mut grid = Grid::new();
        grid.allocate(2);
        let a = State {
            coarse_i: 1,
            coarse_j: -1,
        };
        let b = State {
            coarse_i: 1,
            coarse_j: 0,
        };
        *grid.get_or_insert(0, a, || 3).unwrap() += 2;
        *grid.get_or_insert(0, b, || 7).unwrap() += 1;
        *grid.get_or_insert(0, a, || 0).unwrap() += 2;
        assert_eq!(grid.len(), 2);
        assert_eq!(grid.get(0, a), Some(&7));
        assert_eq!(grid.get_mut(0, b).as_deref(), Some(&8));
        assert_eq!(grid.get(1, a), None);
    }
}
